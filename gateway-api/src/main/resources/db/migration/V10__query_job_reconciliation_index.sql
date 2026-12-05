CREATE INDEX ix_query_job_reconcilable
    ON query_job (status, updated_at, query_id, attempt);
