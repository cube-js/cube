DROP TABLE IF EXISTS ledger CASCADE;

CREATE TABLE ledger (
    id INTEGER PRIMARY KEY,
    date TIMESTAMP NOT NULL,
    operation TEXT NOT NULL,
    lat NUMERIC NOT NULL,
    lng NUMERIC NOT NULL,
    credit NUMERIC NOT NULL,
    debit NUMERIC NOT NULL
);

INSERT INTO ledger (id, date, operation, lat, lng, credit, debit) VALUES
    (1, '2024-01-01 10:00:00', 'usage', 10, 20, 100, 10),
    (2, '2024-01-15 11:00:00', 'promo', 10, 20, 50, 5),
    (3, '2024-01-20 12:00:00', 'refund', 30, 40, 20, 2),
    (4, '2024-02-03 09:00:00', 'usage', 30, 40, 200, 20),
    (5, '2024-02-10 08:00:00', 'promo', 10, 20, 70, 7);
