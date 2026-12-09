DROP TABLE IF EXISTS wide_series_orders CASCADE;

CREATE TABLE wide_series_orders (
    id INTEGER PRIMARY KEY,
    created_at TIMESTAMP NOT NULL,
    amount NUMERIC NOT NULL
);

-- A few orders spread over ten years, so most points of a day or hour series are empty and a
-- shifted series or window changes the result.
INSERT INTO wide_series_orders (id, created_at, amount) VALUES
    (1, '2017-01-01 00:00:00', 10),
    (2, '2017-01-03 08:00:00', 20),
    (3, '2017-01-03 21:00:00', 30),
    (4, '2019-06-15 12:00:00', 40),
    (5, '2021-02-28 23:59:59', 50),
    (6, '2024-02-29 06:00:00', 60),
    (7, '2025-03-01 01:00:00', 70),
    (8, '2025-03-07 13:00:00', 80),
    (9, '2025-12-31 23:00:00', 90),
    (10, '2026-12-09 10:00:00', 100);
