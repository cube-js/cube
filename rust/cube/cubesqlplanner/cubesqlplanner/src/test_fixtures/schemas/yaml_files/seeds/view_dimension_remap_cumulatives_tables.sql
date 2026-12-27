DROP TABLE IF EXISTS rc_calendar CASCADE;
DROP TABLE IF EXISTS rc_orders CASCADE;
DROP TABLE IF EXISTS rc_returns CASCADE;

CREATE TABLE rc_calendar (
    dt TIMESTAMP PRIMARY KEY,
    period_start TIMESTAMP NOT NULL
);

-- Two calendar months: Jan 1-3 and Jan 4-7.
INSERT INTO rc_calendar (dt, period_start)
SELECT d, CASE WHEN d < '2026-01-04' THEN '2026-01-01'::timestamp ELSE '2026-01-04'::timestamp END
FROM generate_series('2026-01-01'::timestamp, '2026-01-07'::timestamp, interval '1 day') AS d;

CREATE TABLE rc_orders (
    order_id INTEGER PRIMARY KEY,
    paid_date TIMESTAMP NOT NULL,
    fulfilled_date TIMESTAMP
);

-- Paid on Jan 2, 3, 5; fulfilled on Jan 4 and 6, order 2 never.
INSERT INTO rc_orders (order_id, paid_date, fulfilled_date) VALUES
    (1, '2026-01-02', '2026-01-04'),
    (2, '2026-01-03', NULL),
    (3, '2026-01-05', '2026-01-06');

CREATE TABLE rc_returns (
    return_id INTEGER PRIMARY KEY,
    returned_date TIMESTAMP NOT NULL
);

INSERT INTO rc_returns (return_id, returned_date) VALUES
    (1, '2026-01-03'),
    (2, '2026-01-06');
