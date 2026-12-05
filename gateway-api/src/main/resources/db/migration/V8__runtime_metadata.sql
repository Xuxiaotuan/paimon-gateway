ALTER TABLE query_job
    ADD COLUMN max_rows_override INTEGER;

ALTER TABLE query_job
    ADD CONSTRAINT ck_query_job_max_rows_override CHECK (
        max_rows_override IS NULL OR max_rows_override > 0);

CREATE TABLE runtime_metadata_request (
    tenant_id VARCHAR(255) NOT NULL,
    catalog_name VARCHAR(255) NOT NULL,
    schema_name VARCHAR(255) NOT NULL,
    table_name VARCHAR(255) NOT NULL,
    metadata_kind VARCHAR(32) NOT NULL,
    generation BIGINT NOT NULL,
    query_id UUID,
    attempt INTEGER,
    requester_id VARCHAR(255) NOT NULL,
    policy_snapshot TEXT NOT NULL,
    cache_json TEXT,
    cached_at TIMESTAMP WITH TIME ZONE,
    expires_at TIMESTAMP WITH TIME ZONE,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT pk_runtime_metadata_request PRIMARY KEY (
        tenant_id, catalog_name, schema_name, table_name, metadata_kind),
    CONSTRAINT ck_runtime_metadata_kind CHECK (
        metadata_kind IN ('snapshots', 'schemas', 'options', 'partitions', 'files')),
    CONSTRAINT ck_runtime_metadata_generation CHECK (generation >= 0),
    CONSTRAINT ck_runtime_metadata_attempt CHECK (attempt IS NULL OR attempt >= 0),
    CONSTRAINT ck_runtime_metadata_query_identity CHECK (
        (query_id IS NULL AND attempt IS NULL) OR (query_id IS NOT NULL AND attempt IS NOT NULL)),
    CONSTRAINT ck_runtime_metadata_cache_times CHECK (
        (cache_json IS NULL AND cached_at IS NULL AND expires_at IS NULL)
        OR (cache_json IS NOT NULL AND cached_at IS NOT NULL AND expires_at IS NOT NULL))
);

CREATE UNIQUE INDEX uq_runtime_metadata_query
    ON runtime_metadata_request (query_id, attempt);

CREATE INDEX ix_runtime_metadata_expiry
    ON runtime_metadata_request (expires_at);
