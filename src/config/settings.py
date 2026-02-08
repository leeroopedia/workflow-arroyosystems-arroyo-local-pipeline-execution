"""
Pipeline configuration settings.

Manages configuration for the local pipeline execution workflow,
including database type, checkpoint intervals, parallelism, and
storage backend settings. Mirrors the Arroyo config system used
in crates/arroyo/src/run.rs.
"""

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

import yaml


@dataclass
class DatabaseConfig:
    """Database backend configuration."""

    db_type: str = "sqlite"
    sqlite_path: Optional[Path] = None


@dataclass
class StorageConfig:
    """State and checkpoint storage configuration."""

    checkpoint_url: str = ""
    state_dir: Optional[str] = None
    backup_interval_secs: int = 60


@dataclass
class ControllerConfig:
    """Embedded controller configuration."""

    rpc_port: int = 0
    scheduler: str = "embedded"


@dataclass
class ApiConfig:
    """Local API server configuration."""

    http_port: int = 0
    auth_mode: str = "none"


@dataclass
class PipelineConfig:
    """Top-level configuration for a local pipeline execution.

    This mirrors the Arroyo configuration structure set up in
    ``run.rs:L436-L454``, where the database is switched to SQLite,
    the scheduler is set to embedded, and the default sink is stdout.

    Attributes:
        name: Optional pipeline name (defaults to "query").
        query: The SQL query string to execute.
        query_file: Path to a file containing the SQL query.
        parallelism: Number of parallel subtasks (default 1).
        force: Force start even if state dir is for a different query.
        state_dir: Directory or URL for checkpoint and metadata storage.
        default_sink: Default output sink ("stdout" or "blackhole").
        checkpoint_interval_secs: Seconds between periodic checkpoints.
        database: Database backend configuration.
        storage: Storage backend configuration.
        controller: Controller configuration.
        api: API server configuration.
    """

    name: Optional[str] = None
    query: Optional[str] = None
    query_file: Optional[str] = None
    parallelism: int = 1
    force: bool = False
    state_dir: Optional[str] = None
    default_sink: str = "stdout"
    checkpoint_interval_secs: int = 10
    database: DatabaseConfig = field(default_factory=DatabaseConfig)
    storage: StorageConfig = field(default_factory=StorageConfig)
    controller: ControllerConfig = field(default_factory=ControllerConfig)
    api: ApiConfig = field(default_factory=ApiConfig)

    def resolve_query(self) -> str:
        """Resolve the SQL query from either the direct string or a file.

        Returns:
            The SQL query text.

        Raises:
            ValueError: If neither query nor query_file is set.
            FileNotFoundError: If query_file does not exist.
        """
        if self.query:
            return self.query

        if self.query_file:
            path = Path(self.query_file)
            if not path.exists():
                raise FileNotFoundError(f"Query file not found: {path}")
            return path.read_text(encoding="utf-8").strip()

        raise ValueError(
            "Either 'query' or 'query_file' must be provided in configuration"
        )


def load_config(config_path: Optional[str] = None) -> PipelineConfig:
    """Load pipeline configuration from a YAML file.

    If no path is provided, returns a default configuration. Environment
    variables prefixed with ``ARROYO_`` override file-based settings:

    - ``ARROYO_PARALLELISM``: parallelism count
    - ``ARROYO_STATE_DIR``: state directory path
    - ``ARROYO_CHECKPOINT_INTERVAL``: checkpoint interval in seconds

    Args:
        config_path: Optional path to a YAML configuration file.

    Returns:
        A populated PipelineConfig instance.
    """
    cfg = PipelineConfig()

    if config_path:
        path = Path(config_path)
        if path.exists():
            with open(path, "r", encoding="utf-8") as f:
                data = yaml.safe_load(f) or {}

            # Top-level fields
            cfg.name = data.get("name", cfg.name)
            cfg.query = data.get("query", cfg.query)
            cfg.query_file = data.get("query_file", cfg.query_file)
            cfg.parallelism = data.get("parallelism", cfg.parallelism)
            cfg.force = data.get("force", cfg.force)
            cfg.state_dir = data.get("state_dir", cfg.state_dir)
            cfg.default_sink = data.get("default_sink", cfg.default_sink)
            cfg.checkpoint_interval_secs = data.get(
                "checkpoint_interval_secs", cfg.checkpoint_interval_secs
            )

            # Nested configs
            if "database" in data:
                db = data["database"]
                cfg.database.db_type = db.get("type", cfg.database.db_type)
                if "sqlite_path" in db:
                    cfg.database.sqlite_path = Path(db["sqlite_path"])

            if "storage" in data:
                st = data["storage"]
                cfg.storage.checkpoint_url = st.get(
                    "checkpoint_url", cfg.storage.checkpoint_url
                )
                cfg.storage.state_dir = st.get("state_dir", cfg.storage.state_dir)
                cfg.storage.backup_interval_secs = st.get(
                    "backup_interval_secs", cfg.storage.backup_interval_secs
                )

    # Environment variable overrides
    if env_par := os.environ.get("ARROYO_PARALLELISM"):
        cfg.parallelism = int(env_par)

    if env_state := os.environ.get("ARROYO_STATE_DIR"):
        cfg.state_dir = env_state

    if env_ckpt := os.environ.get("ARROYO_CHECKPOINT_INTERVAL"):
        cfg.checkpoint_interval_secs = int(env_ckpt)

    return cfg
