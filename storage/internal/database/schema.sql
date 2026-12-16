CREATE DOMAIN storage_uint64 AS numeric(20,0)
    CHECK (VALUE BETWEEN 0 AND 18446744073709551615);

CREATE TABLE controller (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    controller_term storage_uint64 NOT NULL DEFAULT 0
);
INSERT INTO controller DEFAULT VALUES;

CREATE TABLE packages (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    type bytea NOT NULL,
    version bytea NOT NULL,
    identity_hash bytea NOT NULL UNIQUE CHECK (octet_length(identity_hash) = 32),
    sha256 bytea NOT NULL CHECK (octet_length(sha256) = 32),
    manifest bytea NOT NULL,
    bundle bytea NOT NULL
);

CREATE TABLE objects (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    object_id bytea NOT NULL,
    identity_hash bytea NOT NULL UNIQUE CHECK (octet_length(identity_hash) = 32),
    published boolean NOT NULL DEFAULT false,
    package_id bigint REFERENCES packages,
    epoch storage_uint64 NOT NULL DEFAULT 0,
    worker_id bytea,
    lease_until timestamptz,
    revision storage_uint64 NOT NULL DEFAULT 0,
    kv_bytes integer NOT NULL DEFAULT 0 CHECK (kv_bytes >= 0),
    CHECK ((worker_id IS NULL) = (lease_until IS NULL)),
    CHECK (NOT published OR package_id IS NOT NULL)
);

CREATE TABLE object_kv (
    object_id bigint REFERENCES objects,
    key bytea CHECK (octet_length(key) <= 256),
    value bytea NOT NULL,
    PRIMARY KEY (object_id, key)
);

CREATE TABLE receipts (
    object_id bigint REFERENCES objects,
    request_hash bytea CHECK (octet_length(request_hash) = 32),
    request_id bytea NOT NULL,
    operation bytea NOT NULL,
    outcome bytea NOT NULL,
    epoch storage_uint64 NOT NULL,
    revision storage_uint64 NOT NULL,
    PRIMARY KEY (object_id, request_hash)
);
