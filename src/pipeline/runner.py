"""
Pipeline submission, compilation, and execution monitoring.

Implements the ``run_pipeline`` function from ``run.rs:L147-L230`` and the
``wait_for_state`` polling loop from ``run.rs:L44-L65``. The runner handles:

1. Validating the SQL query via the local API
2. Checking for existing pipelines with the same query (for resume)
3. Creating or resuming the pipeline
4. Polling the pipeline state until it reaches "Running"
5. Reporting the dashboard URL

The controller drives the pipeline through its state machine:
    Created -> Compiling -> Scheduling -> Running

During Scheduling, the ``EmbeddedScheduler`` (``embedded.rs:L46-L86``)
spawns worker tasks as in-process async tasks rather than separate OS
processes.
"""

import logging
import sys
import time
from typing import Optional

from src.cluster.local_cluster import LocalCluster
from src.config.settings import PipelineConfig

logger = logging.getLogger(__name__)


class PipelineRunner:
    """Submits, monitors, and manages a streaming SQL pipeline.

    Attributes:
        cluster: A LocalCluster instance for API access.
        config: The pipeline configuration.
        pipeline_id: The ID of the running pipeline (set after submission).
    """

    def __init__(self, cluster: LocalCluster, config: PipelineConfig) -> None:
        self.cluster = cluster
        self.config = config
        self.pipeline_id: Optional[str] = None

    def submit(self) -> str:
        """Submit the SQL query for validation and compilation.

        Follows the logic in ``run.rs:L147-L230``:

        1. Wait for the API to become available
        2. Validate the SQL query
        3. Check for an existing pipeline with the same query
        4. Resume or create the pipeline

        Returns:
            The pipeline ID.

        Raises:
            SystemExit: If the query has validation errors.
            RuntimeError: If the state directory belongs to a different query
                and ``force`` is not set.
        """
        query = self.config.resolve_query()

        # Step 1: Wait for API
        if not self.cluster.wait_for_ready():
            logger.error("API server did not start up; see logs for details")
            sys.exit(1)

        # Step 2: Validate the query
        errors = self.cluster.validate_query(query)
        if errors:
            print("There were some issues with the provided query:", file=sys.stderr)
            for error in errors:
                print(f"  * {error}", file=sys.stderr)
            sys.exit(1)

        logger.info("Query validated successfully")

        # Step 3: Check for existing pipeline with same query
        existing = self.cluster.get_pipelines()
        matching = [p for p in existing if p.get("query") == query]

        if matching:
            pipeline = matching[0]
            pipeline_id = pipeline["id"]
            logger.info("Pipeline already exists in database as %s", pipeline_id)
            self.cluster.patch_pipeline(pipeline_id, stop="none")
        else:
            # Check if DB has pipelines for a different query
            if existing:
                msg = (
                    "The specified state is for a different pipeline; this likely "
                    "means either the state directory is incorrect or the query "
                    "is incorrect."
                )
                if self.config.force:
                    logger.warning("%s", msg)
                    logger.warning("--force was supplied, so continuing anyway")
                else:
                    logger.error("%s", msg)
                    raise RuntimeError(
                        "Exiting... if you would like to continue pass --force"
                    )

            name = self.config.name or "query"
            pipeline_id = self.cluster.create_pipeline(
                name=name,
                query=query,
                parallelism=self.config.parallelism,
            )
            logger.info("Created pipeline %s", pipeline_id)

        self.pipeline_id = pipeline_id
        return pipeline_id

    def wait_for_state(
        self,
        expected_states: list[str],
        poll_interval: float = 0.1,
    ) -> str:
        """Poll until the pipeline reaches one of the expected states.

        Mirrors ``wait_for_state`` in ``run.rs:L44-L65``. The controller
        transitions the pipeline through: Created -> Compiling -> Scheduling
        -> Running.

        Args:
            expected_states: Target state strings to wait for.
            poll_interval: Seconds between state checks.

        Returns:
            The final observed state.

        Raises:
            RuntimeError: If the pipeline transitions to "Failed".
            ValueError: If no pipeline has been submitted yet.
        """
        if not self.pipeline_id:
            raise ValueError("No pipeline submitted — call submit() first")

        last_state = ""
        while True:
            state = self.cluster.get_pipeline_state(self.pipeline_id) or "Unknown"

            if state != last_state:
                if last_state:
                    logger.info("Job transitioned to %s", state)
                last_state = state

            if state in expected_states:
                return state

            if state == "Failed":
                raise RuntimeError("Job transitioned to Failed")

            time.sleep(poll_interval)

    def run(self) -> str:
        """Submit the pipeline and wait for it to reach Running state.

        This is the main entry point that combines ``submit()`` and
        ``wait_for_state(["Running"])``.

        Returns:
            The pipeline ID.
        """
        pipeline_id = self.submit()
        self.wait_for_state(["Running"])

        port = self.cluster.config.api.http_port or 8000
        logger.info(
            "Pipeline running... dashboard at http://localhost:%d/pipelines/%s",
            port,
            pipeline_id,
        )

        return pipeline_id
