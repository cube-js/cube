DROP TABLE IF EXISTS vdx_calendar CASCADE;
DROP TABLE IF EXISTS vdx_sites CASCADE;
DROP TABLE IF EXISTS vdx_site_status CASCADE;
DROP TABLE IF EXISTS vdx_carts CASCADE;

CREATE TABLE vdx_calendar AS
SELECT d::date AS dt_ts, to_char(d, 'YYYY') AS dt_year, to_char(d, 'YYYY-MM') AS dt_year_month
FROM generate_series(DATE '2024-01-01', DATE '2026-12-31', INTERVAL '1 day') d;

CREATE TABLE vdx_sites (
    msid TEXT PRIMARY KEY,
    country TEXT NOT NULL
);

INSERT INTO vdx_sites (msid, country) VALUES
    ('s1', 'US'),
    ('s2', 'US'),
    ('s3', 'DE'),
    ('s4', 'DE');

-- Lead nurturing today: s1, s2, s4. Only s2 was first ready in 2026.
CREATE TABLE vdx_site_status (
    msid TEXT PRIMARY KEY,
    is_lead_nurturing BOOLEAN NOT NULL,
    first_ready_date DATE NOT NULL
);

INSERT INTO vdx_site_status (msid, is_lead_nurturing, first_ready_date) VALUES
    ('s1', true, '2025-05-10'),
    ('s2', true, '2026-02-03'),
    ('s3', false, '2024-11-20'),
    ('s4', true, '2024-11-20');

-- Created in 2026: 2026-01: c1, c5 (s1), 2026-03: c2 (s2), 2026-04: c4 (s4).
-- Paid in 2026: 2026-01: c1 (s1), c3 (s3), 2026-02: c5 (s1), 2026-04: c4 (s4).
CREATE TABLE vdx_carts (
    id TEXT PRIMARY KEY,
    msid TEXT NOT NULL,
    created_date DATE NOT NULL,
    paid_date DATE
);

INSERT INTO vdx_carts (id, msid, created_date, paid_date) VALUES
    ('c1', 's1', '2026-01-10', '2026-01-12'),
    ('c2', 's2', '2026-03-02', NULL),
    ('c3', 's3', '2025-12-20', '2026-01-05'),
    ('c4', 's4', '2026-04-15', '2026-04-16'),
    ('c5', 's1', '2026-01-20', '2026-02-01');
