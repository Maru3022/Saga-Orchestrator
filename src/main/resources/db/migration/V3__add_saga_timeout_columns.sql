-- V3__add_saga_timeout_columns.sql
-- Persistent step deadline, compensation progress and optimistic locking for saga timeouts

ALTER TABLE saga_instances ADD COLUMN IF NOT EXISTS deadline_at TIMESTAMP;
ALTER TABLE saga_instances ADD COLUMN IF NOT EXISTS compensation_pending VARCHAR(255);
ALTER TABLE saga_instances ADD COLUMN IF NOT EXISTS compensation_attempts INTEGER NOT NULL DEFAULT 0;
ALTER TABLE saga_instances ADD COLUMN IF NOT EXISTS version BIGINT NOT NULL DEFAULT 0;
ALTER TABLE saga_instances ADD COLUMN IF NOT EXISTS user_created_by_saga BOOLEAN NOT NULL DEFAULT FALSE;

-- In-flight sagas created before this migration get a deadline relative to their last update
UPDATE saga_instances
SET deadline_at = updated_at + INTERVAL '120 seconds'
WHERE deadline_at IS NULL
  AND status NOT IN ('COMPLETED', 'COMPENSATED', 'FAILED');

CREATE INDEX IF NOT EXISTS idx_saga_instances_deadline_active
    ON saga_instances(deadline_at)
    WHERE status NOT IN ('COMPLETED', 'COMPENSATED', 'FAILED');
