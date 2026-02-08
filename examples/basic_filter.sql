-- Basic filter pipeline example.
--
-- Uses the built-in impulse source (generates synthetic events)
-- and filters for events where the counter is even.
--
-- Run with:
--   arroyo run examples/basic_filter.sql
--   python scripts/run_pipeline.py examples/basic_filter.sql

SELECT counter, subtask_index
FROM impulse
WHERE counter % 2 = 0;
