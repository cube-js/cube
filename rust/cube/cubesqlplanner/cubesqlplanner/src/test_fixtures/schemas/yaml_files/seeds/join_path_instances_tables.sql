DROP TABLE IF EXISTS orders CASCADE;
DROP TABLE IF EXISTS products CASCADE;
DROP TABLE IF EXISTS stores CASCADE;
DROP TABLE IF EXISTS brands CASCADE;
DROP TABLE IF EXISTS users CASCADE;
DROP TABLE IF EXISTS regions CASCADE;

CREATE TABLE brands (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL
);

INSERT INTO brands (id, name) VALUES
    (1, 'Acme'),
    (2, 'Globex'),
    (3, 'Initech');

CREATE TABLE products (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    brand_id INTEGER NOT NULL,
    released_at TIMESTAMP NOT NULL
);

INSERT INTO products (id, name, brand_id, released_at) VALUES
    (1, 'Anvil', 1, '2024-01-10'),
    (2, 'Laser', 2, '2024-02-20');

CREATE TABLE stores (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    brand_id INTEGER NOT NULL
);

INSERT INTO stores (id, name, brand_id) VALUES
    (1, 'North', 3),
    (2, 'South', 1);

CREATE TABLE regions (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL
);

INSERT INTO regions (id, name) VALUES
    (1, 'East');

CREATE TABLE users (
    id INTEGER PRIMARY KEY,
    city TEXT NOT NULL,
    region_id INTEGER NOT NULL
);

INSERT INTO users (id, city, region_id) VALUES
    (1, 'Berlin', 1);

CREATE TABLE orders (
    id INTEGER PRIMARY KEY,
    status TEXT NOT NULL,
    product_id INTEGER NOT NULL,
    store_id INTEGER NOT NULL,
    customer_id INTEGER NOT NULL
);

INSERT INTO orders (id, status, product_id, store_id, customer_id) VALUES
    (1, 'new', 1, 1, 1),
    (2, 'new', 2, 1, 1),
    (3, 'done', 1, 2, 1),
    (4, 'done', 2, 2, 1);
