"""
Local cluster initialization.

Implements the embedded cluster startup sequence from Arroyo's
``run.rs:L400-L507``. In the Arroyo source, ``arroyo run`` starts an
embedded controller (with gRPC), an API server (HTTP/REST), and an
embedded worker scheduler, all within a single OS process. This module
provides a Python reference that simulates the same lifecycle by driving
the Arroyo API over HTTP.

Architecture reference:
    - ``ControllerServer::new(db).start(guard)`` — starts the gRPC controller
    - ``arroyo_api::start_server(db, guard)`` — starts the HTTP API
    - ``EmbeddedScheduler`` — runs worker tasks as in-process tokio tasks
    - ``MaybeLocalDb::from_dir`` — prepares SQLite state from local or remote storage
"""

import logging
import time
from typing import Optional

import requests

from src.config.settings import PipelineConfig

logger = logging.getLogger(__name__)


class LocalCluster:
    """Manages the lifecycle of a local Arroyo cluster.

    This class wraps the HTTP API exposed by the ``arroyo run`` process.
    It handles waiting for the cluster to become ready, submitting queries,
    and monitoring pipeline state.

    In the Arroyo source the cluster is initialized in ``run.rs:L456-L481``:
    1. Database source is created (SQLite with WAL mode)
    2. Controller server starts on a random port
    3. API server starts on a random (or configured) port
    4. An OpenAPI client is constructed pointing at ``http://localhost:{port}/api``

    Attributes:
        config: The pipeline configuration.
        base_url: The API base URL (e.g., ``http://localhost:8000/api``).
        session: A requests session for HTTP calls.
    """

    def __init__(self, config: PipelineConfig, base_url: Optional[str] = None) -> None:
        self.config = config
        port = config.api.http_port if config.api.http_port != 0 else 8000
        self.base_url = base_url or f"http://localhost:{port}/api"
        self.session = requests.Session()
        self.session.headers.update({"Content-Type": "application/json"})

    def wait_for_ready(self, max_attempts: int = 50, interval: float = 0.1) -> bool:
        """Wait for the local API server to become available.

        Mirrors ``wait_for_connect`` in ``run.rs:L67-L76``, which polls
        the ``/ping`` endpoint up to 50 times with 10ms intervals.

        Args:
            max_attempts: Maximum number of connection attempts.
            interval: Seconds between attempts.

        Returns:
            True if the server became available, False otherwise.
        """
        for attempt in range(1, max_attempts + 1):
            try:
                resp = self.session.get(f"{self.base_url}/v1/ping", timeout=2)
                if resp.ok:
                    logger.info("Cluster API ready after %d attempts", attempt)
                    return True
            except requests.ConnectionError:
                pass
            time.sleep(interval)

        logger.error("Cluster API did not become ready after %d attempts", max_attempts)
        return False

    def validate_query(self, query: str) -> list[str]:
        """Validate a SQL query against the API.

        Calls the ``/v1/pipelines/validate_query`` endpoint, matching
        ``run.rs:L160-L173`` which posts a ``ValidateQueryPost`` body.

        Args:
            query: SQL query text to validate.

        Returns:
            A list of error strings. Empty list means the query is valid.
        """
        resp = self.session.post(
            f"{self.base_url}/v1/pipelines/validate_query",
            json={"query": query},
        )
        resp.raise_for_status()
        return resp.json().get("errors", [])

    def get_pipelines(self) -> list[dict]:
        """List all existing pipelines.

        Paginates through the ``/v1/pipelines`` endpoint, matching
        ``get_pipelines`` in ``run.rs:L122-L145``.

        Returns:
            A list of pipeline dictionaries.
        """
        pipelines: list[dict] = []
        starting_after = ""

        while True:
            params = {}
            if starting_after:
                params["starting_after"] = starting_after

            resp = self.session.get(
                f"{self.base_url}/v1/pipelines", params=params
            )
            resp.raise_for_status()
            data = resp.json()

            entries = data.get("data", [])
            pipelines.extend(entries)

            if entries:
                starting_after = entries[-1]["id"]

            if not data.get("has_more", False):
                break

        return pipelines

    def create_pipeline(
        self,
        name: str,
        query: str,
        parallelism: int = 1,
    ) -> str:
        """Create a new pipeline.

        Mirrors the ``create_pipeline`` API call in ``run.rs:L206-L218``.

        Args:
            name: Pipeline name.
            query: SQL query text.
            parallelism: Number of parallel subtasks.

        Returns:
            The pipeline ID.
        """
        resp = self.session.post(
            f"{self.base_url}/v1/pipelines",
            json={
                "name": name,
                "query": query,
                "parallelism": parallelism,
            },
        )
        resp.raise_for_status()
        return resp.json()["id"]

    def patch_pipeline(self, pipeline_id: str, stop: str) -> dict:
        """Patch a pipeline's stop behavior.

        Used to resume a stopped pipeline (stop=``"none"``) or to initiate
        a checkpoint stop (stop=``"checkpoint"``). See ``run.rs:L183-L188``
        and ``run.rs:L92-L101``.

        Args:
            pipeline_id: The pipeline ID.
            stop: Stop type — ``"none"``, ``"checkpoint"``, ``"immediate"``, etc.

        Returns:
            The API response as a dictionary.
        """
        resp = self.session.patch(
            f"{self.base_url}/v1/pipelines/{pipeline_id}",
            json={"stop": stop},
        )
        resp.raise_for_status()
        return resp.json()

    def get_pipeline_jobs(self, pipeline_id: str) -> list[dict]:
        """Get jobs associated with a pipeline.

        Mirrors ``get_state`` in ``run.rs:L30-L42`` which calls
        ``get_pipeline_jobs`` and extracts the job state.

        Args:
            pipeline_id: The pipeline ID.

        Returns:
            A list of job dictionaries.
        """
        resp = self.session.get(
            f"{self.base_url}/v1/pipelines/{pipeline_id}/jobs"
        )
        resp.raise_for_status()
        return resp.json().get("data", [])

    def get_pipeline_state(self, pipeline_id: str) -> Optional[str]:
        """Get the current state of a pipeline's most recent job.

        Convenience wrapper around ``get_pipeline_jobs``.

        Args:
            pipeline_id: The pipeline ID.

        Returns:
            The state string (e.g., "Running", "Stopped", "Failed"),
            or None if no jobs exist.
        """
        jobs = self.get_pipeline_jobs(pipeline_id)
        if jobs:
            return jobs[0].get("state")
        return None
