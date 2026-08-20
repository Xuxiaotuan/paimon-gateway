CREATE INDEX ix_query_job_owner_updated
    ON query_job (tenant_id, requester_id, updated_at DESC, query_id, attempt);
