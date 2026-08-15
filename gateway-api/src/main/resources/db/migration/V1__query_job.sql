CREATE TABLE query_job (
    query_id UUID NOT NULL,
    attempt INTEGER NOT NULL,
    status VARCHAR(32) NOT NULL,
    intent VARCHAR(32) NOT NULL,
    requester_id VARCHAR(255) NOT NULL,
    tenant_id VARCHAR(255) NOT NULL,
    policy_snapshot JSONB NOT NULL,
    cr_name VARCHAR(255),
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT ck_query_job_attempt_nonnegative CHECK (attempt >= 0),
    CONSTRAINT uq_query_job_query_id_attempt UNIQUE (query_id, attempt)
);

CREATE TABLE query_job_transition_event (
    query_id UUID NOT NULL,
    attempt INTEGER NOT NULL,
    event_id UUID NOT NULL,
    from_status VARCHAR(32) NOT NULL,
    to_status VARCHAR(32) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT pk_query_job_transition_event PRIMARY KEY (query_id, attempt, event_id),
    CONSTRAINT fk_query_job_transition_event_query_job
        FOREIGN KEY (query_id, attempt) REFERENCES query_job (query_id, attempt)
);
