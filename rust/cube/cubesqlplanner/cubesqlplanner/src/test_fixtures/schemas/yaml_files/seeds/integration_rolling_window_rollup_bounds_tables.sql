DROP TABLE IF EXISTS rwb_events CASCADE;

CREATE TABLE rwb_events (
    id INTEGER PRIMARY KEY,
    created_at TIMESTAMP NOT NULL
);

INSERT INTO rwb_events (id, created_at) VALUES
    (1, '2024-01-10 12:00:00'),
    (2, '2024-01-30 12:00:00'),
    (3, '2024-01-31 12:00:00'),
    (4, '2024-02-10 12:00:00'),
    (5, '2024-02-20 12:00:00');
