#!/usr/bin/env python3
"""
Check the status of pipelines running on a local Arroyo cluster.

This utility connects to the local Arroyo API and lists all pipelines
with their current job states. Useful for debugging and monitoring.

Usage:
    python scripts/check_status.py
    python scripts/check_status.py --api-url http://localhost:9000/api
    python scripts/check_status.py --pipeline-id <id>
"""

import argparse
import json
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.cluster.local_cluster import LocalCluster
from src.config.settings import PipelineConfig

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def main() -> None:
    """Check pipeline status."""
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--api-url",
        default="http://localhost:8000/api",
        help="Arroyo API base URL",
    )
    parser.add_argument(
        "--pipeline-id",
        help="Check a specific pipeline by ID",
    )
    args = parser.parse_args()

    config = PipelineConfig()
    cluster = LocalCluster(config, base_url=args.api_url)

    if not cluster.wait_for_ready(max_attempts=5, interval=0.5):
        logger.error("Cannot connect to Arroyo API at %s", args.api_url)
        sys.exit(1)

    if args.pipeline_id:
        state = cluster.get_pipeline_state(args.pipeline_id)
        jobs = cluster.get_pipeline_jobs(args.pipeline_id)
        print(f"Pipeline {args.pipeline_id}: state={state}")
        if jobs:
            print(json.dumps(jobs, indent=2))
    else:
        pipelines = cluster.get_pipelines()
        if not pipelines:
            print("No pipelines found.")
            return

        for p in pipelines:
            state = cluster.get_pipeline_state(p["id"])
            print(f"  [{state or 'Unknown':>12}]  {p['id']}  {p.get('name', '')}")
            query_preview = p.get("query", "")[:80]
            if query_preview:
                print(f"                  SQL: {query_preview}")


if __name__ == "__main__":
    main()
