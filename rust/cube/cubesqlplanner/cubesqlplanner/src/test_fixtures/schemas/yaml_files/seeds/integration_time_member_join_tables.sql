DROP TABLE IF EXISTS dates_dim CASCADE;
DROP TABLE IF EXISTS carts CASCADE;
DROP TABLE IF EXISTS visits CASCADE;

CREATE TABLE dates_dim AS
SELECT d::timestamp AS dt_ts, to_char(d, 'YYYY') AS dt_year,
  date_trunc('month', d)::timestamp AS month_begin
FROM generate_series(DATE '2025-12-01', DATE '2026-02-28', interval '1 day') d;

CREATE TABLE carts (id int, created_date date, created_at timestamp, created_month timestamp);
INSERT INTO carts VALUES
  (1, '2025-12-31', '2025-12-31 02:00:00', '2025-12-01'),
  (2, '2026-01-01', '2026-01-01 02:00:00', '2026-01-01'),
  (3, '2026-01-31', '2026-01-31 02:00:00', '2026-01-01');

CREATE TABLE visits (id int, cart_id int, visited_at timestamp);
INSERT INTO visits VALUES
  (1, 1, '2025-12-31 02:00:00'),
  (2, 2, '2026-01-01 02:00:00'),
  (3, 3, '2026-01-31 02:00:00');
