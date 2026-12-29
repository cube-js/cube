DROP TABLE IF EXISTS vdj_calendar CASCADE;
DROP TABLE IF EXISTS vdj_carts CASCADE;
DROP TABLE IF EXISTS vdj_checkouts CASCADE;
DROP TABLE IF EXISTS vdj_returns CASCADE;

CREATE TABLE vdj_calendar (
    dt DATE PRIMARY KEY,
    dt_year TEXT NOT NULL
);

INSERT INTO vdj_calendar (dt, dt_year) VALUES
    ('2025-12-30', '2025'),
    ('2026-01-02', '2026'),
    ('2026-01-05', '2026'),
    ('2026-01-09', '2026'),
    ('2026-01-10', '2026'),
    ('2026-01-11', '2026'),
    ('2026-01-12', '2026');

-- 2025: 1 (checkout 3). 2026: 3 (checkouts 1, 2 and 4).
CREATE TABLE vdj_checkouts (
    id INTEGER PRIMARY KEY,
    checkout_date DATE NOT NULL
);

INSERT INTO vdj_checkouts (id, checkout_date) VALUES
    (1, '2026-01-10'),
    (2, '2026-01-11'),
    (3, '2025-12-30'),
    (4, '2026-01-12');

-- All three in 2026. A 2026 cart points to the 2025 checkout 3, and no cart
-- points to checkouts 2 and 4.
CREATE TABLE vdj_carts (
    id INTEGER PRIMARY KEY,
    checkout_id INTEGER,
    cart_date DATE NOT NULL
);

INSERT INTO vdj_carts (id, checkout_id, cart_date) VALUES
    (1, 1, '2026-01-09'),
    (2, 3, '2026-01-02'),
    (3, NULL, '2026-01-05');

-- 2025: 1. 2026: 2.
CREATE TABLE vdj_returns (
    id INTEGER PRIMARY KEY,
    return_date DATE NOT NULL
);

INSERT INTO vdj_returns (id, return_date) VALUES
    (1, '2026-01-10'),
    (2, '2025-12-30'),
    (3, '2026-01-12');
