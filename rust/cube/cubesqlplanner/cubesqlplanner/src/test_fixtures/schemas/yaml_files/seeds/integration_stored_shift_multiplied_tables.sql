DROP TABLE IF EXISTS ssm_dates CASCADE;
DROP TABLE IF EXISTS ssm_sales CASCADE;
DROP TABLE IF EXISTS ssm_line_items CASCADE;

-- A calendar whose prior year is 52 weeks back, so a week maps to a week.
CREATE TABLE ssm_dates AS
SELECT d::timestamp                                    AS date_val,
       date_trunc('week', d)::timestamp                AS week_begin,
       (d - INTERVAL '364 days')::timestamp            AS prev_year_date
FROM generate_series(DATE '2004-01-01', DATE '2006-12-31', INTERVAL '1 day') d;

-- One sale per day and store. Amounts encode the day so that a mapping error
-- shows up as a different sum.
CREATE TABLE ssm_sales AS
SELECT row_number() OVER (ORDER BY c.date_val, s.store)    AS id,
       c.date_val                                          AS sale_date,
       s.store,
       (c.date_val::date - DATE '2004-01-01') * s.factor + 1 AS amount
FROM ssm_dates c
         CROSS JOIN (VALUES ('north', 1), ('south', 10)) AS s(store, factor);

-- One to three line items per sale, so a sale summed over its line items
-- counts once per line item.
CREATE TABLE ssm_line_items AS
SELECT row_number() OVER (ORDER BY s.id, k.n) AS id,
       s.id                                   AS sale_id,
       'sku_' || k.n                          AS sku
FROM ssm_sales s
         CROSS JOIN generate_series(1, 3) AS k(n)
WHERE k.n <= 1 + (s.id % 3);
