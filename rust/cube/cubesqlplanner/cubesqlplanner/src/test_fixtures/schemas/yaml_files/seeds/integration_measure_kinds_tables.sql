CREATE EXTENSION IF NOT EXISTS hll;

-- The test templates cast to STRING, which Postgres does not know.
DO $$ BEGIN
    CREATE DOMAIN string AS TEXT;
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

DROP TABLE IF EXISTS measure_kinds_facts CASCADE;

CREATE TABLE measure_kinds_facts (
    id INTEGER NOT NULL,
    customer_id INTEGER NOT NULL,
    status TEXT NOT NULL,
    category TEXT NOT NULL,
    amount NUMERIC(10, 2) NOT NULL,
    created_at TIMESTAMP NOT NULL,
    PRIMARY KEY (id, customer_id)
);

INSERT INTO measure_kinds_facts (id, customer_id, status, category, amount, created_at) VALUES
    (1,  1, 'completed', 'electronics', 150.00, '2024-01-10 10:00:00'),
    (2,  2, 'pending',   'books',        45.00, '2024-01-10 11:00:00'),
    (3,  1, 'completed', 'clothing',     75.00, '2024-01-11 09:00:00'),
    (4,  3, 'cancelled', 'electronics', 200.00, '2024-01-12 14:00:00'),
    (5,  2, 'completed', 'books',        30.00, '2024-01-14 08:00:00'),
    (6,  1, 'completed', 'electronics', 350.00, '2024-01-15 16:00:00'),
    (7,  3, 'pending',   'clothing',     90.00, '2024-01-15 10:00:00'),
    (8,  2, 'completed', 'books',        60.00, '2024-01-18 12:00:00'),
    (9,  1, 'cancelled', 'electronics', 120.00, '2024-01-19 09:00:00'),
    (10, 3, 'completed', 'clothing',    180.00, '2024-01-20 15:00:00');
