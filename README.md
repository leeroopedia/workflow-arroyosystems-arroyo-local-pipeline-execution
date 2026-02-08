# Arroyo Local Pipeline Execution

> Run SQL streaming pipelines locally as a single self-contained process, with checkpoint-based state persistence for seamless resume across restarts.

## Overview

### What is this?

Arroyo is a distributed SQL streaming engine. The **local pipeline execution** mode (`arroyo run`) lets you run a complete streaming pipeline — controller, API server, and worker — inside a single OS process. You write a SQL query, point it at data sources, and the system compiles, schedules, and executes the pipeline locally with results streaming to stdout.

### Why use this?

Running a full distributed Arroyo cluster requires deploying multiple services (API, controller, workers, Postgres). For development, testing, edge deployments, or single-node production use cases, that overhead is unnecessary. `arroyo run` eliminates it by embedding everything in one process with SQLite for metadata, while retaining the full SQL engine, checkpointing, and connector ecosystem.

### When to use this?

Use local pipeline execution when you need to:

- **Prototype SQL queries** against live data sources without cluster setup
- **Run on the edge** where a single node is all you have
- **Test pipeline logic** before deploying to a distributed cluster
- **Process streaming data** in CI/CD or batch-like scenarios

**Example use cases:**
- Filtering and transforming Kafka events locally during development
- Running a windowed aggregation on sensor data on an edge device
- Validating pipeline SQL against the impulse (synthetic) source
- Continuous data processing on a single server without Kubernetes

---

## Quick Start

### Prerequisites

- Python 3.10+
- [Arroyo](https://github.com/ArroyoSystems/arroyo) installed locally (for actual pipeline execution)
- `pip` for Python dependencies

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-arroyosystems-arroyo-local-pipeline-execution.git
cd workflow-arroyosystems-arroyo-local-pipeline-execution
pip install -r requirements.txt
```

### Basic Usage

**With the Arroyo CLI (native execution):**

```bash
# Run a SQL file directly
arroyo run examples/basic_filter.sql

# Run with inline SQL via stdin
echo "SELECT * FROM impulse" | arroyo run

# Run with state persistence for resume
arroyo run --state-dir ./state examples/windowed_aggregation.sql

# Run with custom parallelism
arroyo run --parallelism 4 examples/basic_filter.sql
```

**With the Python reference implementation:**

```bash
# Run against a local Arroyo cluster API
python scripts/run_pipeline.py examples/basic_filter.sql

# Check pipeline status
python scripts/check_status.py
```

---

## Project Structure

```
workflow-arroyosystems-arroyo-local-pipeline-execution/
├── README.md
├── requirements.txt
├── .gitignore
├── config/
│   └── default.yaml              # Default pipeline configuration
├── src/
│   ├── __init__.py
│   ├── config/
│   │   ├── __init__.py
│   │   └── settings.py           # Configuration dataclasses and YAML loading
│   ├── cluster/
│   │   ├── __init__.py
│   │   └── local_cluster.py      # Local cluster API client
│   ├── pipeline/
│   │   ├── __init__.py
│   │   └── runner.py             # Pipeline submission and state monitoring
│   ├── shutdown/
│   │   ├── __init__.py
│   │   └── handler.py            # Graceful shutdown with checkpoint
│   └── storage/
│       ├── __init__.py
│       └── state_manager.py      # SQLite state and backup management
├── scripts/
│   ├── run_pipeline.py           # Main entry point
│   └── check_status.py           # Pipeline status checker
├── examples/
│   ├── basic_filter.sql          # Simple filter on impulse source
│   ├── windowed_aggregation.sql  # Tumbling window aggregation
│   └── kafka_to_stdout.sql       # Kafka source with inline CREATE TABLE
└── tests/
    ├── __init__.py
    ├── test_config.py            # Configuration loading tests
    └── test_state_manager.py     # State management tests
```

**Why this structure?** The workflow has five distinct concerns — configuration, cluster management, pipeline lifecycle, shutdown handling, and state storage — each mapped to its own module under `src/`. This mirrors the separation in Arroyo's Rust codebase where `run.rs` orchestrates `config`, `ControllerServer`, `PipelineShutdownHandler`, and `MaybeLocalDb` as independent components.

---

## Configuration

Configuration can be provided via YAML file, CLI arguments, or environment variables (in order of increasing precedence).

### Key Parameters

| Parameter | CLI Flag | Env Variable | Default | Description |
|-----------|----------|--------------|---------|-------------|
| `parallelism` | `--parallelism` | `ARROYO_PARALLELISM` | `1` | Number of parallel subtask instances |
| `state_dir` | `--state-dir` | `ARROYO_STATE_DIR` | (auto) | Directory for checkpoint and metadata storage |
| `checkpoint_interval_secs` | — | `ARROYO_CHECKPOINT_INTERVAL` | `10` | Seconds between periodic checkpoints |
| `name` | `--name` | — | `query` | Pipeline name |
| `force` | `--force` | — | `false` | Force start if state dir has a different pipeline |
| `default_sink` | — | — | `stdout` | Default output sink when none specified in SQL |

### Configuration File

See [`config/default.yaml`](config/default.yaml) for the full configuration schema with comments.

---

## Detailed Usage

### Step-by-Step Guide

The local pipeline execution follows five steps, matching the [Arroyo source implementation](https://github.com/ArroyoSystems/arroyo/blob/main/crates/arroyo/src/run.rs):

#### 1. Prepare SQL Query

Write your SQL in a `.sql` file. The query can include:
- `CREATE TABLE ... WITH (connector = '...')` for inline source/sink definitions
- Standard SQL `SELECT`, `INSERT INTO`, window functions, joins, aggregations
- References to the built-in `impulse` and `nexmark` sources

```sql
-- examples/basic_filter.sql
SELECT counter, subtask_index
FROM impulse
WHERE counter % 2 = 0;
```

#### 2. Initialize Local Cluster

When `arroyo run` starts, it:
- Configures SQLite as the metadata database (with WAL mode)
- Sets the scheduler to embedded (in-process workers)
- Starts the controller gRPC server on a random port
- Starts the API HTTP server on a random port (or configured port)
- Downloads existing state from remote storage if configured

#### 3. Submit and Compile Pipeline

The SQL is validated and compiled through the Arroyo planner:
- Connection tables are resolved (inline or pre-existing)
- UDFs are compiled if present
- A logical dataflow program is generated
- If a matching pipeline exists from a previous run, it is resumed

#### 4. Execute Pipeline

The controller drives the state machine: `Created → Compiling → Scheduling → Running`. The embedded scheduler spawns worker tasks as in-process async tasks. Data flows through operators with results written to stdout by default.

#### 5. Graceful Shutdown

On `Ctrl+C` (SIGINT) or SIGTERM:
1. A final checkpoint is initiated
2. The system waits up to 120 seconds for checkpoint completion
3. The SQLite database is backed up to remote storage (if configured)
4. The process exits cleanly

A second signal forces immediate exit. State is preserved for resume on the next `arroyo run` invocation with the same query and state directory.

### Advanced Options

```bash
# Resume from previous state (checkpoint-based)
arroyo run --state-dir ./my-pipeline-state query.sql

# Remote state storage (S3)
arroyo run --state-dir s3://my-bucket/pipeline-state query.sql

# Remote state storage (GCS)
arroyo run --state-dir gs://my-bucket/pipeline-state query.sql

# Force start despite state mismatch
arroyo run --force --state-dir ./state query.sql

# Set log level
RUST_LOG=debug arroyo run query.sql
```

---

## Development

### Running Tests

```bash
pip install pytest
pytest tests/ -v
```

### Code Style

This project uses standard Python conventions:
- Type hints on all function signatures
- Docstrings following Google style
- `logging` module for structured output

---

## References

- [Arroyo GitHub Repository](https://github.com/ArroyoSystems/arroyo) — the source streaming engine
- [Arroyo Documentation](https://doc.arroyo.dev) — official docs
- [Getting Started Guide](https://doc.arroyo.dev/getting-started) — installation and first pipeline
- Key source files in Arroyo:
  - [`crates/arroyo/src/run.rs`](https://github.com/ArroyoSystems/arroyo/blob/main/crates/arroyo/src/run.rs) — `arroyo run` implementation
  - [`crates/arroyo/src/main.rs`](https://github.com/ArroyoSystems/arroyo/blob/main/crates/arroyo/src/main.rs) — CLI entry point
  - [`crates/arroyo-controller/src/schedulers/embedded.rs`](https://github.com/ArroyoSystems/arroyo/blob/main/crates/arroyo-controller/src/schedulers/embedded.rs) — embedded scheduler
  - [`crates/arroyo-server-common/src/shutdown.rs`](https://github.com/ArroyoSystems/arroyo/blob/main/crates/arroyo-server-common/src/shutdown.rs) — graceful shutdown framework

---

## License

This project is provided under the MIT License. The [Arroyo](https://github.com/ArroyoSystems/arroyo) project itself uses the Apache 2.0 License.
