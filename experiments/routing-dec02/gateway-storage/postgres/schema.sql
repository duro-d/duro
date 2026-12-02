CREATE TABLE placement (
    object_id integer PRIMARY KEY,
    worker text NOT NULL,
    epoch integer NOT NULL,
    effects integer NOT NULL DEFAULT 0
);
CREATE TABLE receipt (
    object_id integer REFERENCES placement,
    request_id text NOT NULL,
    reply integer NOT NULL,
    PRIMARY KEY (object_id, request_id)
);

-- Each call runs in one state transaction. Every test request increments by one.
CREATE FUNCTION apply_request(obj integer, req text, target text, generation integer)
RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    current_row placement%ROWTYPE;
    saved_reply integer;
BEGIN
    SELECT * INTO STRICT current_row FROM placement WHERE object_id = obj FOR UPDATE;
    SELECT reply INTO saved_reply FROM receipt WHERE object_id = obj AND request_id = req;
    IF FOUND THEN
        RETURN 'REPLAY:' || saved_reply;
    END IF;
    IF (current_row.worker, current_row.epoch) <> (target, generation) THEN
        RETURN 'STALE';
    END IF;
    UPDATE placement SET effects = effects + 1 WHERE object_id = obj RETURNING effects INTO saved_reply;
    INSERT INTO receipt VALUES (obj, req, saved_reply);
    RETURN 'APPLIED:' || saved_reply;
END
$$;
