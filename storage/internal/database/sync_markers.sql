CREATE TABLE sync_markers (
    slot smallint PRIMARY KEY,
    value boolean NOT NULL DEFAULT false
);

INSERT INTO sync_markers (slot) SELECT generate_series(0, 63);
