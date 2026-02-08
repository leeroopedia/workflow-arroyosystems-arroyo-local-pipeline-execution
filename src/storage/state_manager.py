"""
SQLite state management and backup.

Implements the ``MaybeLocalDb`` struct from ``run.rs:L232-L345`` and the
``schedule_db_backups`` function from ``run.rs:L348-L379``.

In Arroyo, pipeline metadata is stored in SQLite (with WAL mode enabled).
When a remote storage backend (S3, GCS) is configured:
- On startup, the SQLite file is downloaded from remote storage
- During execution, periodic backups (every 60s) upload the SQLite file
- On graceful shutdown, a final backup is triggered

This enables checkpoint-based resume across process restarts: the next
``arroyo run`` invocation downloads the previous SQLite state, finds the
matching pipeline, and resumes from the last checkpoint.
"""

import logging
import shutil
import sqlite3
import tempfile
import threading
import time
from pathlib import Path
from typing import Optional

logger = logging.getLogger(__name__)


class StateManager:
    """Manages SQLite state persistence and optional remote backup.

    In Arroyo, ``MaybeLocalDb`` (``run.rs:L232-L345``) handles:
    - Fetching an existing SQLite database from remote storage on startup
    - Opening a read-only connection for backup operations
    - Creating SQLite backups and uploading to remote storage
    - Cleaning up temporary files

    This Python implementation provides the local SQLite management.
    Remote backup hooks are represented as callback interfaces.

    Attributes:
        state_dir: Base directory for state storage.
        db_path: Path to the SQLite database file.
        backup_interval: Seconds between periodic backups.
    """

    def __init__(
        self,
        state_dir: str,
        db_path: Optional[Path] = None,
        backup_interval: int = 60,
    ) -> None:
        self.state_dir = Path(state_dir)
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = db_path or (self.state_dir / "state.sqlite")
        self.backup_interval = backup_interval
        self._stop_event = threading.Event()
        self._backup_thread: Optional[threading.Thread] = None

    def init_database(self) -> Path:
        """Initialize the SQLite database with WAL mode.

        Mirrors the database initialization in ``main.rs:L233-L301``:
        SQLite is opened, WAL mode is enabled, and foreign keys are
        turned on.

        Returns:
            Path to the initialized database file.
        """
        conn = sqlite3.connect(str(self.db_path))
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA foreign_keys=ON")

            # Create minimal schema if it doesn't exist
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS cluster_info (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL DEFAULT 'default'
                )
                """
            )

            # Ensure a cluster record exists
            cursor = conn.execute("SELECT COUNT(*) FROM cluster_info")
            if cursor.fetchone()[0] == 0:
                import uuid

                conn.execute(
                    "INSERT INTO cluster_info (id, name) VALUES (?, 'default')",
                    (str(uuid.uuid4()),),
                )

            conn.commit()
            logger.info("Database initialized at %s", self.db_path)
        finally:
            conn.close()

        return self.db_path

    def backup(self, dest_dir: Optional[Path] = None) -> Path:
        """Create a backup of the SQLite database.

        Mirrors ``MaybeLocalDb::backup`` in ``run.rs:L292-L345``:
        creates a SQLite backup to a temporary file, which can then be
        uploaded to remote storage.

        Args:
            dest_dir: Directory for the backup file. Defaults to system temp.

        Returns:
            Path to the backup file.
        """
        dest_dir = dest_dir or Path(tempfile.gettempdir())
        backup_name = f"arroyo-db-backup-{int(time.time())}.sqlite"
        backup_path = dest_dir / backup_name

        logger.info("Backing up database to %s", backup_path)
        start = time.monotonic()

        source_conn = sqlite3.connect(str(self.db_path))
        backup_conn = sqlite3.connect(str(backup_path))
        try:
            source_conn.backup(backup_conn)
        finally:
            backup_conn.close()
            source_conn.close()

        elapsed = time.monotonic() - start
        logger.info("Database backup completed in %.3f seconds", elapsed)

        return backup_path

    def start_periodic_backups(self) -> None:
        """Start periodic database backups in a background thread.

        Mirrors ``schedule_db_backups`` in ``run.rs:L348-L379``, which
        runs a tokio task that backs up the database every 60 seconds
        and also responds to on-demand backup requests.
        """
        if self._backup_thread and self._backup_thread.is_alive():
            logger.warning("Periodic backup already running")
            return

        self._stop_event.clear()
        self._backup_thread = threading.Thread(
            target=self._backup_loop, daemon=True, name="db-backup"
        )
        self._backup_thread.start()
        logger.info(
            "Started periodic database backups every %ds", self.backup_interval
        )

    def _backup_loop(self) -> None:
        """Background loop that creates periodic backups."""
        while not self._stop_event.wait(self.backup_interval):
            try:
                backup_path = self.backup()
                # In a real implementation, this would upload to remote storage.
                # For local-only mode, we just keep the latest backup.
                latest = self.state_dir / "state.sqlite.backup"
                shutil.move(str(backup_path), str(latest))
            except Exception:
                logger.exception("Failed to back up database")

    def stop_periodic_backups(self) -> None:
        """Stop the periodic backup thread."""
        self._stop_event.set()
        if self._backup_thread:
            self._backup_thread.join(timeout=5)
            logger.info("Periodic database backups stopped")
