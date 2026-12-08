CREATE TABLE retention_metrics (
    game_id TEXT NOT NULL,
    cohort_date DATE NOT NULL,
    activity_date DATE NOT NULL,
    installed_users BIGINT NOT NULL CHECK (installed_users > 0),
    returned_users BIGINT NOT NULL CHECK (returned_users BETWEEN 0 AND installed_users),
    PRIMARY KEY (game_id, cohort_date)
);
CREATE VIEW retention_dashboard AS
SELECT *, round(100.0 * returned_users / installed_users, 4) AS d1_percent
FROM retention_metrics;

-- Distinct classified inputs; replays do not count as extra delivery attempts.
CREATE TABLE event_audit (
    game_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    reason TEXT NOT NULL,
    event_date DATE NOT NULL,
    PRIMARY KEY (game_id, user_id, event_id, reason)
);
