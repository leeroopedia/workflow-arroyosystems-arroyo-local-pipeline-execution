"""Tests for state management and database operations."""

import sqlite3
import tempfile
from pathlib import Path

from src.storage.state_manager import StateManager


class TestStateManager:
    """Tests for StateManager."""

    def test_init_database_creates_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            mgr = StateManager(state_dir=tmpdir)
            db_path = mgr.init_database()
            assert db_path.exists()

    def test_init_database_wal_mode(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            mgr = StateManager(state_dir=tmpdir)
            db_path = mgr.init_database()

            conn = sqlite3.connect(str(db_path))
            cursor = conn.execute("PRAGMA journal_mode")
            mode = cursor.fetchone()[0]
            conn.close()
            assert mode == "wal"

    def test_init_database_creates_cluster_info(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            mgr = StateManager(state_dir=tmpdir)
            db_path = mgr.init_database()

            conn = sqlite3.connect(str(db_path))
            cursor = conn.execute("SELECT COUNT(*) FROM cluster_info")
            count = cursor.fetchone()[0]
            conn.close()
            assert count == 1

    def test_backup_creates_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            mgr = StateManager(state_dir=tmpdir)
            mgr.init_database()

            backup_dir = Path(tmpdir) / "backups"
            backup_dir.mkdir()
            backup_path = mgr.backup(dest_dir=backup_dir)
            assert backup_path.exists()

    def test_idempotent_init(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            mgr = StateManager(state_dir=tmpdir)
            path1 = mgr.init_database()
            path2 = mgr.init_database()
            assert path1 == path2

            conn = sqlite3.connect(str(path2))
            cursor = conn.execute("SELECT COUNT(*) FROM cluster_info")
            count = cursor.fetchone()[0]
            conn.close()
            # Should still have exactly one record (not duplicated)
            assert count == 1
