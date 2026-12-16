UPDATE objects
SET revision = 1
WHERE revision = 0 AND EXISTS (
    SELECT 1 FROM reservations WHERE object_id = objects.id AND state = 'pending'
);
