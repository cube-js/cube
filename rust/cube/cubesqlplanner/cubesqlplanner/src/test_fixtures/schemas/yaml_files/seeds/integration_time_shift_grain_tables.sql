DROP TABLE IF EXISTS tsg_events CASCADE;

-- A row every 5 hours, so that every period of every granularity has rows on
-- both sides of its boundaries, each with an amount of its own.
CREATE TABLE tsg_events AS
SELECT
    n AS id,
    TIMESTAMPTZ '2023-01-01 00:30:00+00' + n * INTERVAL '5 hours' AS created_at,
    (n * n) % 1009 AS amount
FROM generate_series(0, 5300) AS n;
