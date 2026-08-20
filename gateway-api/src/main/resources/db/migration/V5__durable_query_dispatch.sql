ALTER TABLE query_job ADD COLUMN catalog VARCHAR(255);
ALTER TABLE query_job ADD COLUMN schema_name VARCHAR(255);
ALTER TABLE query_job ADD COLUMN approved_sql TEXT;

UPDATE query_job
SET catalog = 'legacy',
    schema_name = 'legacy',
    approved_sql = 'SELECT 1'
WHERE catalog IS NULL;

ALTER TABLE query_job ALTER COLUMN catalog SET NOT NULL;
ALTER TABLE query_job ALTER COLUMN schema_name SET NOT NULL;
ALTER TABLE query_job ALTER COLUMN approved_sql SET NOT NULL;

ALTER TABLE query_job
    ADD CONSTRAINT uq_query_job_tenant_query_attempt UNIQUE (tenant_id, query_id, attempt);

CREATE TABLE query_submission_claim (
    tenant_id VARCHAR(255) NOT NULL,
    idempotency_key VARCHAR(255) NOT NULL,
    query_id UUID NOT NULL,
    attempt INTEGER NOT NULL,
    original_sql_sha256 VARCHAR(64) NOT NULL,
    submission_fingerprint_sha256 VARCHAR(64) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT pk_query_submission_claim PRIMARY KEY (tenant_id, idempotency_key),
    CONSTRAINT uq_query_submission_claim_job UNIQUE (query_id, attempt),
    CONSTRAINT ck_query_submission_claim_attempt CHECK (attempt >= 0),
    CONSTRAINT fk_query_submission_claim_job
        FOREIGN KEY (tenant_id, query_id, attempt) REFERENCES query_job (tenant_id, query_id, attempt)
);

CREATE TABLE query_dispatch_outbox (
    query_id UUID NOT NULL,
    attempt INTEGER NOT NULL,
    dispatch_state VARCHAR(16) NOT NULL,
    lease_until TIMESTAMP WITH TIME ZONE,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
    dispatched_at TIMESTAMP WITH TIME ZONE,
    CONSTRAINT pk_query_dispatch_outbox PRIMARY KEY (query_id, attempt),
    CONSTRAINT ck_query_dispatch_state CHECK (dispatch_state IN ('PENDING', 'DISPATCHING', 'DISPATCHED')),
    CONSTRAINT ck_query_dispatch_attempt CHECK (attempt >= 0),
    CONSTRAINT fk_query_dispatch_job
        FOREIGN KEY (query_id, attempt) REFERENCES query_job (query_id, attempt)
);

CREATE INDEX ix_query_dispatch_pending
    ON query_dispatch_outbox (dispatch_state, lease_until, created_at);

ALTER TABLE query_audit_event
    DROP CONSTRAINT ck_query_audit_callback_identity;

ALTER TABLE query_audit_event
    ADD CONSTRAINT ck_query_audit_callback_identity CHECK (
        (event_type = 'QUERY_CALLBACK'
            AND query_id IS NOT NULL
            AND attempt IS NOT NULL
            AND callback_event_id IS NOT NULL)
        OR (event_type <> 'QUERY_CALLBACK' AND callback_event_id IS NULL));
