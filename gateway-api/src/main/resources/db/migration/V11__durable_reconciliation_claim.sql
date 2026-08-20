ALTER TABLE query_job
    ADD COLUMN reconcile_after TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP;

ALTER TABLE query_job
    ADD COLUMN reconcile_lease_until TIMESTAMP WITH TIME ZONE;

UPDATE query_job
SET reconcile_after = updated_at;

ALTER TABLE query_job
    ALTER COLUMN reconcile_after SET NOT NULL;

DROP INDEX ix_query_job_reconcilable;

CREATE INDEX ix_query_job_reconcilable
    ON query_job (status, reconcile_after, reconcile_lease_until, updated_at, query_id, attempt);
