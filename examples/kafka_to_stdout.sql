-- Kafka source to stdout pipeline example.
--
-- Reads JSON events from a Kafka topic, applies a filter, and
-- writes results to stdout. Demonstrates inline CREATE TABLE
-- connection definition (no separate connection setup required).
--
-- Prerequisites:
--   - A running Kafka broker at localhost:9092
--   - A topic named 'events' with JSON messages containing
--     a 'level' field
--
-- Run with:
--   arroyo run examples/kafka_to_stdout.sql
--   python scripts/run_pipeline.py examples/kafka_to_stdout.sql

CREATE TABLE events (
    event_id TEXT,
    level TEXT,
    message TEXT,
    timestamp TIMESTAMP
) WITH (
    connector = 'kafka',
    bootstrap_servers = 'localhost:9092',
    topic = 'events',
    type = 'source',
    format = 'json'
);

SELECT event_id, level, message
FROM events
WHERE level = 'ERROR';
