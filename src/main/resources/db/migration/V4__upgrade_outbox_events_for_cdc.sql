-- V4__upgrade_outbox_events_for_cdc.sql
-- Extend the existing transactional outbox schema for Debezium's Outbox Event Router.
-- Keep the legacy polling/status columns intact for backward compatibility.

ALTER TABLE outbox_events
    ADD COLUMN aggregate_type VARCHAR(100),
    ADD COLUMN aggregate_id VARCHAR(100);

UPDATE outbox_events
SET aggregate_type = 'SagaInstance',
    aggregate_id = COALESCE(correlation_id, saga_id::TEXT, id::TEXT)
WHERE aggregate_type IS NULL
   OR aggregate_id IS NULL;

ALTER TABLE outbox_events
    ALTER COLUMN aggregate_type SET NOT NULL,
    ALTER COLUMN aggregate_id SET NOT NULL,
    ALTER COLUMN payload TYPE JSONB USING CASE
        WHEN payload IS JSON THEN payload::JSONB
        ELSE to_jsonb(payload)
    END,
    ALTER COLUMN created_at TYPE TIMESTAMPTZ USING created_at AT TIME ZONE 'UTC',
    ALTER COLUMN published_at TYPE TIMESTAMPTZ USING published_at AT TIME ZONE 'UTC';

CREATE INDEX IF NOT EXISTS idx_outbox_events_aggregate_type_created_at
    ON outbox_events(aggregate_type, created_at);

CREATE INDEX IF NOT EXISTS idx_outbox_events_aggregate_id
    ON outbox_events(aggregate_id);
