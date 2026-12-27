DROP TABLE IF EXISTS phone_calls CASCADE;
DROP TABLE IF EXISTS dispositions CASCADE;
DROP TABLE IF EXISTS user_teams CASCADE;
DROP TABLE IF EXISTS users CASCADE;
DROP TABLE IF EXISTS teams CASCADE;

CREATE TABLE teams (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL);
CREATE TABLE user_teams (
    id INTEGER PRIMARY KEY,
    user_id INTEGER NOT NULL,
    team_id INTEGER NOT NULL
);
CREATE TABLE dispositions (id TEXT PRIMARY KEY, label TEXT NOT NULL);
CREATE TABLE phone_calls (
    id TEXT PRIMARY KEY,
    user_id INTEGER NOT NULL,
    answered BOOLEAN NOT NULL,
    machine BOOLEAN NOT NULL,
    disposition_id TEXT NOT NULL
);

-- User 1 belongs to both teams, so each of their calls counts once in each.
INSERT INTO teams VALUES (10, 'A'), (20, 'B');
INSERT INTO users VALUES (1, 'u1@example.com'), (2, 'u2@example.com'), (3, 'u3@example.com');
INSERT INTO user_teams VALUES (1, 1, 10), (2, 2, 10), (3, 1, 20), (4, 3, 20);
INSERT INTO dispositions VALUES ('d1', 'Interested'), ('d2', 'Not interested');
INSERT INTO phone_calls VALUES
    ('c1', 1, TRUE, FALSE, 'd1'),
    ('c2', 1, FALSE, FALSE, 'd2'),
    ('c3', 2, TRUE, FALSE, 'd1'),
    ('c4', 2, TRUE, TRUE, 'd2'),
    ('c5', 3, TRUE, FALSE, 'd2');
