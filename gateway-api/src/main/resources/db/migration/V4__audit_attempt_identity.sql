ALTER TABLE query_audit_event
    ADD COLUMN attempt INTEGER;

ALTER TABLE query_audit_event
    ADD COLUMN callback_event_id UUID;

UPDATE query_audit_event
SET attempt = 0
WHERE query_id IS NOT NULL;

UPDATE query_audit_event
SET callback_event_id = source_event_id
WHERE event_type = 'QUERY_CALLBACK';

UPDATE query_audit_event
SET source_event_id = NULL
WHERE event_type <> 'QUERY_SUBMITTED';

ALTER TABLE query_audit_event
    DROP CONSTRAINT uq_query_audit_source;

ALTER TABLE query_audit_event
    ADD CONSTRAINT ck_query_audit_attempt_nonnegative CHECK (attempt IS NULL OR attempt >= 0);

ALTER TABLE query_audit_event
    ADD CONSTRAINT ck_query_audit_attempt_identity CHECK (
        (query_id IS NULL AND attempt IS NULL)
        OR (query_id IS NOT NULL AND attempt IS NOT NULL));

ALTER TABLE query_audit_event
    ADD CONSTRAINT ck_query_audit_callback_identity CHECK (
        (event_type = 'QUERY_CALLBACK' AND callback_event_id IS NOT NULL)
        OR (event_type <> 'QUERY_CALLBACK' AND callback_event_id IS NULL));

ALTER TABLE query_audit_event
    ADD CONSTRAINT uq_query_audit_callback UNIQUE (query_id, attempt, callback_event_id);

ALTER TABLE query_audit_event
    ADD CONSTRAINT uq_query_audit_submission UNIQUE (query_id, attempt, source_event_id);
