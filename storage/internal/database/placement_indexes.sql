CREATE INDEX objects_worker_scan ON objects
    ((sha256(worker_id)), (substring(object_id, 1, 256))) WHERE lease_until IS NOT NULL;
CREATE INDEX objects_expiry_scan ON objects
    (lease_until, (substring(object_id, 1, 256))) WHERE lease_until IS NOT NULL;
CREATE INDEX objects_placement_order ON objects
    ((substring(object_id, 1, 256))) WHERE lease_until IS NOT NULL;
CREATE INDEX transfers_pending_scan ON transfers (object_id)
    WHERE is_current AND phase IN (1, 2);
CREATE INDEX transfers_pending_target_scan ON transfers ((sha256(target_worker)), object_id)
    WHERE is_current AND phase IN (1, 2);
CREATE INDEX transfers_pending_source_scan ON transfers ((sha256(source_worker)), object_id)
    WHERE is_current AND phase IN (1, 2) AND source_worker IS NOT NULL;
