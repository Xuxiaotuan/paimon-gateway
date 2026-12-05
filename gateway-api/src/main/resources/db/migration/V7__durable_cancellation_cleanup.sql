ALTER TABLE query_dispatch_outbox
    DROP CONSTRAINT ck_query_dispatch_state;

ALTER TABLE query_dispatch_outbox
    ADD CONSTRAINT ck_query_dispatch_state CHECK (
        dispatch_state IN ('PENDING', 'DISPATCHING', 'DISPATCHED', 'CANCEL_PENDING', 'CANCELLED'));
