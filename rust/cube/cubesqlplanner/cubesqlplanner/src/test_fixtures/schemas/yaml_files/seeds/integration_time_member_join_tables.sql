DROP TABLE IF EXISTS dates_dim CASCADE;
DROP TABLE IF EXISTS carts CASCADE;

CREATE TABLE dates_dim AS
SELECT d::timestamp AS dt_ts, to_char(d, 'YYYY') AS dt_year
FROM generate_series(DATE '2025-12-01', DATE '2026-02-28', interval '1 day') d;

CREATE TABLE carts (id int, created_date date);
INSERT INTO carts VALUES (1, '2025-12-31'), (2, '2026-01-01'), (3, '2026-01-31');
