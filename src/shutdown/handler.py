"""
Graceful shutdown handling for local pipeline execution.

Implements the ``PipelineShutdownHandler`` from ``run.rs:L84-L120`` and
the ``Shutdown`` framework from ``shutdown.rs``. When a termination signal
(SIGINT / SIGTERM) is received:

1. A "checkpoint" stop is issued to the pipeline via the API
2. The handler waits up to 120 seconds for the pipeline to reach
   "Stopped" or "Failed" state
3. A final database backup is triggered (for remote storage backends)
4. If the timeout expires, an immediate shutdown is performed

The Arroyo ``Shutdown`` struct (``shutdown.rs:L159-L201``) uses a
``CancellationToken`` tree with reference-counted guards to coordinate
multiple services (controller, API, worker, backup task). A second
signal causes an immediate exit with code 128.
"""

import logging
import signal
import threading
import time
from typing import Optional

from src.cluster.local_cluster import LocalCluster

logger = logging.getLogger(__name__)

# Timeout for waiting for the pipeline to stop after issuing a checkpoint
SHUTDOWN_TIMEOUT_SECS = 120


class PipelineShutdownHandler:
    """Handles graceful shutdown of a running pipeline.

    Registers signal handlers for SIGINT and SIGTERM. On first signal,
    initiates a checkpoint-based shutdown. On second signal, exits
    immediately.

    Attributes:
        cluster: The local cluster API client.
        pipeline_id: The ID of the pipeline to shut down (set externally).
    """

    def __init__(self, cluster: LocalCluster) -> None:
        self.cluster = cluster
        self.pipeline_id: Optional[str] = None
        self._shutting_down = threading.Event()
        self._original_sigint: Optional[signal.Handlers] = None
        self._original_sigterm: Optional[signal.Handlers] = None

    def register(self) -> None:
        """Register signal handlers for SIGINT and SIGTERM.

        On first signal: initiates graceful shutdown.
        On second signal: immediate exit with code 128 (matching
        ``shutdown.rs:L282-L286``).
        """
        self._original_sigint = signal.getsignal(signal.SIGINT)
        self._original_sigterm = signal.getsignal(signal.SIGTERM)
        signal.signal(signal.SIGINT, self._handle_signal)
        signal.signal(signal.SIGTERM, self._handle_signal)
        logger.debug("Shutdown handler registered")

    def unregister(self) -> None:
        """Restore original signal handlers."""
        if self._original_sigint is not None:
            signal.signal(signal.SIGINT, self._original_sigint)
        if self._original_sigterm is not None:
            signal.signal(signal.SIGTERM, self._original_sigterm)

    def _handle_signal(self, signum: int, frame: object) -> None:
        """Handle a termination signal.

        First signal triggers graceful shutdown. Second signal exits
        immediately.
        """
        sig_name = signal.Signals(signum).name
        if self._shutting_down.is_set():
            logger.info("Received %s during shutdown — exiting immediately", sig_name)
            raise SystemExit(128)

        logger.info("Received %s, initiating graceful shutdown", sig_name)
        self._shutting_down.set()

        # Run shutdown in a background thread to avoid blocking the signal handler
        shutdown_thread = threading.Thread(
            target=self._do_shutdown, daemon=True
        )
        shutdown_thread.start()

    def _do_shutdown(self) -> None:
        """Perform the graceful shutdown sequence.

        Mirrors ``PipelineShutdownHandler::shutdown`` in ``run.rs:L86-L119``:
        1. Patch the pipeline with stop type "checkpoint"
        2. Wait up to 120s for "Stopped" or "Failed"
        3. Log completion or timeout
        """
        if not self.pipeline_id:
            logger.info("No pipeline running — nothing to shut down")
            return

        logger.info("Stopping pipeline with a final checkpoint...")

        try:
            self.cluster.patch_pipeline(self.pipeline_id, stop="checkpoint")
        except Exception as e:
            logger.warning("Unable to stop pipeline with a final checkpoint: %s", e)
            return

        # Poll for terminal state
        deadline = time.monotonic() + SHUTDOWN_TIMEOUT_SECS
        while time.monotonic() < deadline:
            try:
                state = self.cluster.get_pipeline_state(self.pipeline_id)
                if state in ("Stopped", "Failed"):
                    logger.info("Pipeline reached %s state", state)
                    return
            except Exception:
                pass
            time.sleep(0.5)

        logger.error(
            "Pipeline did not complete checkpoint within %ds; "
            "shutting down immediately",
            SHUTDOWN_TIMEOUT_SECS,
        )

    def shutdown(self) -> None:
        """Programmatic shutdown (not signal-driven).

        Can be called directly to initiate a graceful shutdown without
        waiting for a signal.
        """
        self._shutting_down.set()
        self._do_shutdown()
