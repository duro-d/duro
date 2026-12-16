CREATE TABLE reservations (
    token_hash bytea PRIMARY KEY CHECK (octet_length(token_hash) = 32),
    token bytea NOT NULL CHECK (octet_length(token) > 0),
    object_id bigint NOT NULL REFERENCES objects,
    worker_id bytea NOT NULL CHECK (octet_length(worker_id) > 0),
    epoch storage_uint64 NOT NULL CHECK (epoch > 0),
    operation bytea NOT NULL,
    state text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'abandoned', 'completed'))
);

CREATE UNIQUE INDEX reservations_one_pending_per_object
    ON reservations (object_id) WHERE state = 'pending';
