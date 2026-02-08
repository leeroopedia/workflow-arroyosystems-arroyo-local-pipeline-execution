-- Windowed aggregation pipeline example.
--
-- Counts events per subtask in 10-second tumbling windows
-- using the built-in impulse source.
--
-- Run with:
--   arroyo run examples/windowed_aggregation.sql
--   python scripts/run_pipeline.py examples/windowed_aggregation.sql

SELECT
    subtask_index,
    COUNT(*) AS event_count,
    hop(interval '2 seconds', interval '10 seconds') AS window
FROM impulse
GROUP BY subtask_index, window;
