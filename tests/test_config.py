"""Tests for configuration loading and validation."""

import os
import tempfile
from pathlib import Path

import pytest
import yaml

from src.config.settings import PipelineConfig, load_config


class TestPipelineConfig:
    """Tests for PipelineConfig."""

    def test_default_values(self) -> None:
        cfg = PipelineConfig()
        assert cfg.parallelism == 1
        assert cfg.force is False
        assert cfg.default_sink == "stdout"
        assert cfg.checkpoint_interval_secs == 10
        assert cfg.database.db_type == "sqlite"

    def test_resolve_query_inline(self) -> None:
        cfg = PipelineConfig(query="SELECT 1")
        assert cfg.resolve_query() == "SELECT 1"

    def test_resolve_query_from_file(self) -> None:
        with tempfile.NamedTemporaryFile(
            mode="w", suffix=".sql", delete=False
        ) as f:
            f.write("SELECT * FROM test")
            f.flush()
            cfg = PipelineConfig(query_file=f.name)
            assert cfg.resolve_query() == "SELECT * FROM test"
        os.unlink(f.name)

    def test_resolve_query_missing_file(self) -> None:
        cfg = PipelineConfig(query_file="/nonexistent/query.sql")
        with pytest.raises(FileNotFoundError):
            cfg.resolve_query()

    def test_resolve_query_no_source(self) -> None:
        cfg = PipelineConfig()
        with pytest.raises(ValueError, match="Either 'query' or 'query_file'"):
            cfg.resolve_query()


class TestLoadConfig:
    """Tests for the load_config function."""

    def test_default_config(self) -> None:
        cfg = load_config()
        assert cfg.parallelism == 1
        assert cfg.name is None

    def test_from_yaml(self) -> None:
        data = {
            "name": "test-pipeline",
            "parallelism": 4,
            "query": "SELECT 1",
            "checkpoint_interval_secs": 30,
            "database": {"type": "sqlite"},
        }
        with tempfile.NamedTemporaryFile(
            mode="w", suffix=".yaml", delete=False
        ) as f:
            yaml.dump(data, f)
            f.flush()
            cfg = load_config(f.name)

        assert cfg.name == "test-pipeline"
        assert cfg.parallelism == 4
        assert cfg.query == "SELECT 1"
        assert cfg.checkpoint_interval_secs == 30
        os.unlink(f.name)

    def test_env_overrides(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("ARROYO_PARALLELISM", "8")
        monkeypatch.setenv("ARROYO_STATE_DIR", "/tmp/test-state")
        monkeypatch.setenv("ARROYO_CHECKPOINT_INTERVAL", "60")

        cfg = load_config()
        assert cfg.parallelism == 8
        assert cfg.state_dir == "/tmp/test-state"
        assert cfg.checkpoint_interval_secs == 60
