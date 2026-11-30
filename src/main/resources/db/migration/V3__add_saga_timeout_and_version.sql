-- V3__add_saga_timeout_and_version.sql
-- Saga Reliability Hardening (P1):
--   * deadline_at — дедлайн ожидания ответа от сервиса для конкретного шага саги;
--   * version    — колонка оптимистической блокировки (@Version) для защиты от потери обновлений.
--
-- Совместимость с существующими данными:
--   * deadline_at добавляется как NULLABLE (старые строки остаются с NULL — timeout-монитор их игнорирует);
--   * version добавляется с NOT NULL DEFAULT 0 (backfill существующих строк значением 0).

ALTER TABLE saga_instances
    ADD COLUMN IF NOT EXISTS deadline_at TIMESTAMP;

ALTER TABLE saga_instances
    ADD COLUMN IF NOT EXISTS version BIGINT NOT NULL DEFAULT 0;

-- Индекс для поиска просроченных экземпляров timeout-монитором: (status, deadline_at).
CREATE INDEX IF NOT EXISTS idx_saga_instances_status_deadline
    ON saga_instances(status, deadline_at);
