DROP TABLE IF EXISTS local_time_sales CASCADE;

CREATE TABLE local_time_sales (
    id INTEGER PRIMARY KEY,
    sale_date DATE NOT NULL,
    sold_at TIMESTAMP NOT NULL,
    tz_offset_seconds INTEGER NOT NULL,
    amount INTEGER NOT NULL
);

INSERT INTO local_time_sales (id, sale_date, sold_at, tz_offset_seconds, amount) VALUES
    (1, '2025-01-01', '2025-01-01 03:00:00', -28800, 10),
    (2, '2025-01-02', '2025-01-02 03:00:00', -28800, 20),
    (3, '2025-01-03', '2025-01-03 03:00:00', 3600, 30);
