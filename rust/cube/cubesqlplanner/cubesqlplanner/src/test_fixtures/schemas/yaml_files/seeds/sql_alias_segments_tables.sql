DROP TABLE IF EXISTS orders CASCADE;
DROP TABLE IF EXISTS users CASCADE;

CREATE TABLE users (
    id INTEGER PRIMARY KEY,
    city TEXT NOT NULL
);

INSERT INTO users (id, city) VALUES
    (1, 'Berlin'),
    (2, 'Paris');

CREATE TABLE orders (
    id INTEGER PRIMARY KEY,
    buyer_id INTEGER NOT NULL,
    status TEXT NOT NULL
);

INSERT INTO orders (id, buyer_id, status) VALUES
    (1, 1, 'completed'),
    (2, 1, 'new'),
    (3, 2, 'completed'),
    (4, 2, 'completed');
