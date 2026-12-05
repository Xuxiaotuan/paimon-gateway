ALTER TABLE query_job
    ADD COLUMN export_format VARCHAR(16) NOT NULL DEFAULT 'CSV';

CREATE TABLE query_result (
    query_id UUID NOT NULL,
    attempt INTEGER NOT NULL,
    tenant_id VARCHAR(255) NOT NULL,
    requester_id VARCHAR(255) NOT NULL,
    format VARCHAR(16) NOT NULL,
    result_uri VARCHAR(2048) NOT NULL,
    size_bytes BIGINT NOT NULL,
    checksum_sha256 VARCHAR(64) NOT NULL,
    expires_at TIMESTAMP WITH TIME ZONE NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT pk_query_result PRIMARY KEY (query_id, attempt),
    CONSTRAINT ck_query_result_attempt_nonnegative CHECK (attempt >= 0),
    CONSTRAINT ck_query_result_size_positive CHECK (size_bytes > 0)
);

CREATE TABLE query_result_revocation (
    query_id UUID NOT NULL,
    attempt INTEGER NOT NULL,
    revoked_at TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT pk_query_result_revocation PRIMARY KEY (query_id, attempt),
    CONSTRAINT ck_query_result_revocation_attempt_nonnegative CHECK (attempt >= 0)
);

CREATE INDEX ix_query_result_expiry ON query_result (expires_at);
