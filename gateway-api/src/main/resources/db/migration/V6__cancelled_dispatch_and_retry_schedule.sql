DROP INDEX ix_query_dispatch_pending;

ALTER TABLE query_dispatch_outbox
    DROP CONSTRAINT ck_query_dispatch_state;

ALTER TABLE query_dispatch_outbox
    ADD COLUMN dispatch_attempt_count INTEGER NOT NULL DEFAULT 0;

ALTER TABLE query_dispatch_outbox
    ADD COLUMN next_attempt_at TIMESTAMP WITH TIME ZONE;

UPDATE query_dispatch_outbox
SET next_attempt_at = created_at
WHERE next_attempt_at IS NULL;

ALTER TABLE query_dispatch_outbox
    ALTER COLUMN next_attempt_at SET NOT NULL;

ALTER TABLE query_dispatch_outbox
    ADD CONSTRAINT ck_query_dispatch_state CHECK (
        dispatch_state IN ('PENDING', 'DISPATCHING', 'DISPATCHED', 'CANCELLED'));

ALTER TABLE query_dispatch_outbox
    ADD CONSTRAINT ck_query_dispatch_attempt_count CHECK (dispatch_attempt_count >= 0);

CREATE INDEX ix_query_dispatch_pending
    ON query_dispatch_outbox (dispatch_state, next_attempt_at, lease_until, updated_at);
