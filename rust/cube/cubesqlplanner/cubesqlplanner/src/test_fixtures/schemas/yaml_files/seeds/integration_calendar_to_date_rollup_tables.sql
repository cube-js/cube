DROP TABLE IF EXISTS ctd_days CASCADE;
DROP TABLE IF EXISTS ctd_orders CASCADE;

-- Retail month 2 opens on March 3 and month 3 on April 7.
CREATE TABLE ctd_days (
    date_val TIMESTAMP PRIMARY KEY,
    retail_month_begin TIMESTAMP NOT NULL
);

INSERT INTO ctd_days (date_val, retail_month_begin)
SELECT
    d,
    CASE
        WHEN d < TIMESTAMP '2024-04-07' THEN TIMESTAMP '2024-03-03'
        ELSE TIMESTAMP '2024-04-07'
    END
FROM generate_series(TIMESTAMP '2024-03-03', TIMESTAMP '2024-05-04', INTERVAL '1 day') AS gs(d);

CREATE TABLE ctd_orders (
    id INTEGER PRIMARY KEY,
    created_at TIMESTAMP NOT NULL,
    amount INTEGER NOT NULL
);

-- Order 2 is dated after April 1 but before the retail month opens, so counting
-- from the calendar month gives a different total.
INSERT INTO ctd_orders (id, created_at, amount) VALUES
    (1, '2024-03-20', 1),
    (2, '2024-04-03', 10),
    (3, '2024-04-08', 100),
    (4, '2024-04-10', 1000),
    (5, '2024-04-22', 10000);
