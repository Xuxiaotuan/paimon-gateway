ALTER TABLE query_job ADD COLUMN execution_owner VARCHAR(128);
ALTER TABLE query_job ADD COLUMN execution_lease_until TIMESTAMP WITH TIME ZONE;

ALTER TABLE query_job ADD CONSTRAINT ck_query_job_execution_lease_pair CHECK (
    (execution_owner IS NULL AND execution_lease_until IS NULL)
    OR (execution_owner IS NOT NULL AND execution_lease_until IS NOT NULL)
);

CREATE INDEX ix_query_job_execution_lease
    ON query_job (
        execution_backend, status, execution_lease_until, execution_owner, query_id, attempt
    );
