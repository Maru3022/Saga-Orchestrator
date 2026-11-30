package org.example.model;

import java.util.List;

public enum SagaStatus {
    STARTED,
    USER_CREATED,
    NOTIFICATION_SENT,
    NOTIFICATION_FAILED,
    CABINET_CREATING,
    CABINET_CREATED,
    CABINET_FAILED,
    NUTRITION_CALCULATING,
    NUTRITION_CALCULATED,
    NUTRITION_FAILED,
    COMPLETED,
    COMPENSATING,
    COMPENSATED,
    FAILED;

    /** Статусы, в которых сага ждёт ответа от сервиса и имеет активный дедлайн. */
    private static final List<SagaStatus> AWAITING_RESPONSE = List.of(
            STARTED, USER_CREATED, NOTIFICATION_SENT, CABINET_CREATED);

    /** Терминальные статусы — любые переходы (компенсация/retry) запрещены. */
    private static final List<SagaStatus> TERMINAL = List.of(COMPLETED, COMPENSATED, FAILED);

    /** Статусы, из которых запрещены retry и повторная компенсация. */
    private static final List<SagaStatus> NOT_RETRYABLE = List.of(
            COMPLETED, COMPENSATED, FAILED, COMPENSATING);

    public boolean isTerminal() {
        return TERMINAL.contains(this);
    }

    public static List<SagaStatus> awaitingResponseStatuses() {
        return AWAITING_RESPONSE;
    }

    public static List<SagaStatus> terminalStatuses() {
        return TERMINAL;
    }

    public static List<SagaStatus> notRetryableStatuses() {
        return NOT_RETRYABLE;
    }
}
