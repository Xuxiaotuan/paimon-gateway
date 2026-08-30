ALTER TABLE query_job ADD COLUMN execution_backend VARCHAR(16) NOT NULL DEFAULT 'FLINK';

ALTER TABLE query_job ADD CONSTRAINT ck_query_job_execution_backend
    CHECK (execution_backend IN ('FLINK', 'PEKKO'));

DROP INDEX ix_query_job_reconcilable;

CREATE INDEX ix_query_job_reconcilable
    ON query_job (execution_backend, status, reconcile_after, reconcile_lease_until, updated_at, query_id, attempt);
