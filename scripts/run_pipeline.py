#!/usr/bin/env python3
"""
Run a SQL streaming pipeline locally via the Arroyo API.

This is the main entry point for the local pipeline execution workflow.
It mirrors the ``arroyo run`` CLI command (``crates/arroyo/src/run.rs``),
driving the full lifecycle:

1. Load configuration (from file, CLI args, or environment)
2. Initialize state storage (SQLite with optional remote backup)
3. Connect to the local Arroyo cluster API
4. Submit and validate the SQL query
5. Monitor the pipeline until it reaches "Running"
6. Handle graceful shutdown on Ctrl+C

Usage:
    # Run with a SQL file
    python scripts/run_pipeline.py examples/basic_filter.sql

    # Run with inline SQL
    python scripts/run_pipeline.py --query "SELECT * FROM impulse"

    # Run with custom config
    python scripts/run_pipeline.py --config config/default.yaml examples/basic_filter.sql

    # Run with custom parallelism and state directory
    python scripts/run_pipeline.py --parallelism 4 --state-dir ./state examples/basic_filter.sql

    # Show help
    python scripts/run_pipeline.py --help
"""

import argparse
import logging
import sys
from pathlib import Path

# Ensure project root is on the path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.cluster.local_cluster import LocalCluster
from src.config.settings import PipelineConfig, load_config
from src.pipeline.runner import PipelineRunner
from src.shutdown.handler import PipelineShutdownHandler
from src.storage.state_manager import StateManager

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def parse_args() -> argparse.Namespace:
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "query_file",
        nargs="?",
        help="Path to a SQL file containing the pipeline query",
    )
    parser.add_argument(
        "--query",
        help="Inline SQL query string (alternative to query_file)",
    )
    parser.add_argument(
        "--name",
        help="Name for this pipeline (default: 'query')",
    )
    parser.add_argument(
        "--config",
        dest="config_file",
        help="Path to a YAML configuration file",
    )
    parser.add_argument(
        "--parallelism",
        type=int,
        default=None,
        help="Number of parallel subtasks (default: 1)",
    )
    parser.add_argument(
        "--state-dir",
        help="Directory for checkpoint and metadata storage",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Force start even if state dir is for a different pipeline",
    )
    parser.add_argument(
        "--api-url",
        help="Arroyo API base URL (default: http://localhost:8000/api)",
    )
    return parser.parse_args()


def main() -> None:
    """Main entry point for local pipeline execution."""
    args = parse_args()

    # Load configuration (file-based + env overrides)
    config = load_config(args.config_file)

    # Apply CLI overrides
    if args.query:
        config.query = args.query
    if args.query_file:
        config.query_file = args.query_file
    if args.name:
        config.name = args.name
    if args.parallelism is not None:
        config.parallelism = args.parallelism
    if args.state_dir:
        config.state_dir = args.state_dir
    if args.force:
        config.force = True

    # Validate that we have a query
    if not config.query and not config.query_file:
        logger.error("No query provided. Use --query or pass a SQL file.")
        sys.exit(1)

    logger.info("Starting Arroyo local pipeline execution")

    # Step 1: Initialize state storage
    state_dir = config.state_dir or "./state"
    state_mgr = StateManager(
        state_dir=state_dir,
        backup_interval=config.storage.backup_interval_secs,
    )
    db_path = state_mgr.init_database()
    logger.info("State database at %s", db_path)

    # Step 2: Start periodic backups
    state_mgr.start_periodic_backups()

    # Step 3: Connect to cluster
    cluster = LocalCluster(config, base_url=args.api_url)

    # Step 4: Set up shutdown handler
    shutdown_handler = PipelineShutdownHandler(cluster)
    shutdown_handler.register()

    try:
        # Step 5: Submit and run pipeline
        runner = PipelineRunner(cluster, config)
        pipeline_id = runner.run()

        # Set the pipeline ID on the shutdown handler so Ctrl+C triggers
        # a checkpoint-based stop
        shutdown_handler.pipeline_id = pipeline_id

        logger.info("Pipeline %s is running. Press Ctrl+C to stop.", pipeline_id)

        # Block until shutdown signal
        import time

        while True:
            time.sleep(1)

    except KeyboardInterrupt:
        logger.info("Shutdown initiated by user")
    except Exception:
        logger.exception("Pipeline execution failed")
        sys.exit(1)
    finally:
        shutdown_handler.unregister()
        state_mgr.stop_periodic_backups()


if __name__ == "__main__":
    main()
