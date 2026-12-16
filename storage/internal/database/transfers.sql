CREATE TABLE transfers (
    transition_hash bytea PRIMARY KEY CHECK (octet_length(transition_hash) = 32),
    transition_id bytea NOT NULL CHECK (octet_length(transition_id) > 0),
    object_id bigint NOT NULL REFERENCES objects,
    phase smallint NOT NULL CHECK (phase IN (1, 2, 3)),
    is_current boolean NOT NULL DEFAULT true,
    replaces_id bytea,
    source_worker bytea,
    source_epoch storage_uint64 CHECK (source_epoch > 0),
    source_until timestamptz,
    target_worker bytea NOT NULL CHECK (octet_length(target_worker) > 0),
    target_epoch storage_uint64 CHECK (target_epoch > 0),
    target_until timestamptz,
    CHECK ((source_worker IS NULL) = (source_epoch IS NULL)),
    CHECK ((source_worker IS NULL) = (source_until IS NULL)),
    CHECK (phase <> 1 OR source_worker IS NOT NULL),
    CHECK ((phase = 1) = (target_epoch IS NULL)),
    CHECK ((target_epoch IS NULL) = (target_until IS NULL)),
    CHECK (source_epoch IS NULL OR target_epoch IS NULL OR target_epoch > source_epoch)
);

CREATE UNIQUE INDEX transfers_one_current_per_object
    ON transfers (object_id) WHERE is_current;
