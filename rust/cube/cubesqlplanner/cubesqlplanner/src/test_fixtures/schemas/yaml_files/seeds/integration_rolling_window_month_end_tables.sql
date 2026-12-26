DROP TABLE IF EXISTS rw_month_end_events CASCADE;

CREATE TABLE rw_month_end_events (
    id SERIAL PRIMARY KEY,
    created_at TIMESTAMP NOT NULL
);

-- One row a day, late in the evening, so a count is the number of days read.
INSERT INTO rw_month_end_events (created_at)
SELECT day + INTERVAL '23 hours'
FROM generate_series('2023-01-01'::timestamp, '2025-12-31'::timestamp, '1 day') AS day;
