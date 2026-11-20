-- +goose Up
CREATE TABLE alert_events (
    id          bigserial PRIMARY KEY,
    alert_id    text NOT NULL,
    kind        text NOT NULL,
    raised_at   text NOT NULL,
    payload     jsonb NOT NULL,
    recorded_at timestamptz NOT NULL,
    UNIQUE (alert_id, kind, raised_at)
);
CREATE INDEX alert_events_recorded_idx ON alert_events (recorded_at DESC, id DESC);

CREATE TABLE incident_events (
    id          bigserial PRIMARY KEY,
    incident_id text NOT NULL,
    kind        text NOT NULL,
    started_at  text NOT NULL,
    payload     jsonb NOT NULL,
    recorded_at timestamptz NOT NULL,
    UNIQUE (incident_id, kind, started_at)
);

-- +goose Down
DROP TABLE incident_events;
DROP TABLE alert_events;
