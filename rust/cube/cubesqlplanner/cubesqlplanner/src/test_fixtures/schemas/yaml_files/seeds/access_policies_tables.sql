DROP TABLE IF EXISTS ap_transfers CASCADE;
DROP TABLE IF EXISTS ap_line_items CASCADE;
DROP TABLE IF EXISTS ap_orders CASCADE;
DROP TABLE IF EXISTS ap_customers CASCADE;

CREATE TABLE ap_customers (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    tier TEXT NOT NULL
);

INSERT INTO ap_customers (id, name, tier) VALUES
    (1, 'Ann', 'gold'),
    (2, 'Bob', 'silver');

CREATE TABLE ap_orders (
    id INTEGER PRIMARY KEY,
    customer_id INTEGER NOT NULL,
    status TEXT NOT NULL,
    region TEXT NOT NULL,
    amount NUMERIC(10, 2) NOT NULL,
    created_at TIMESTAMP NOT NULL
);

INSERT INTO ap_orders (id, customer_id, status, region, amount, created_at) VALUES
    (1, 1, 'completed', 'eu', 100.00, '2025-02-10'),
    (2, 1, 'pending', 'eu', 50.00, '2025-02-20'),
    (3, 2, 'completed', 'us', 70.00, '2025-01-15'),
    (4, 2, 'completed', 'eu', 30.00, '2025-03-05'),
    (5, 1, 'completed', 'us', 20.00, '2025-01-25');

CREATE TABLE ap_line_items (
    id INTEGER PRIMARY KEY,
    order_id INTEGER NOT NULL,
    qty INTEGER NOT NULL
);

INSERT INTO ap_line_items (id, order_id, qty) VALUES
    (1, 1, 4),
    (2, 1, 3),
    (3, 2, 1),
    (4, 3, 5),
    (5, 4, 2);

CREATE TABLE ap_transfers (
    id INTEGER PRIMARY KEY,
    sender_id INTEGER NOT NULL,
    receiver_id INTEGER NOT NULL,
    amount INTEGER NOT NULL
);

INSERT INTO ap_transfers (id, sender_id, receiver_id, amount) VALUES
    (1, 1, 2, 5),
    (2, 2, 1, 7),
    (3, 1, 1, 11);
