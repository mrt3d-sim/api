-- +goose Up
CREATE TABLE stations (
    id     text PRIMARY KEY,
    name   text NOT NULL,
    source text NOT NULL CHECK (source = 'assumption' OR source LIKE 'https://%'),
    note   text NOT NULL DEFAULT ''
);

CREATE TABLE facilities (
    id         text NOT NULL,
    station_id text NOT NULL REFERENCES stations (id),
    ord        integer NOT NULL,
    type       text NOT NULL,
    level      text NOT NULL,
    label_id   text NOT NULL,
    label_en   text NOT NULL,
    source     text NOT NULL CHECK (source = 'assumption' OR source LIKE 'https://%'),
    note       text NOT NULL DEFAULT '',
    PRIMARY KEY (station_id, id)
);

CREATE TABLE timetable_departures (
    station_id     text NOT NULL REFERENCES stations (id),
    day_type       text NOT NULL,
    direction      text NOT NULL,
    departure_time time NOT NULL,
    source         text NOT NULL CHECK (source = 'assumption' OR source LIKE 'https://%'),
    PRIMARY KEY (station_id, day_type, direction, departure_time)
);

-- +goose Down
DROP TABLE timetable_departures;
DROP TABLE facilities;
DROP TABLE stations;
