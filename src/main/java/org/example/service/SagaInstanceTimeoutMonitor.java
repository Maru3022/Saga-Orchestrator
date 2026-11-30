package org.example.service;

import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.metrics.SagaMetrics;
import org.example.model.SagaInstance;
import org.example.model.SagaStatus;
import org.example.repository.SagaInstanceRepository;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;

/**
 * Timeout-монитор для DB-backed саг ({@link SagaInstance}, путь {@code user.created}).
 *
 * <p>Надёжность:
 * <ul>
 *   <li>дедлайн хранится в БД ({@code deadline_at}) → переживает рестарт приложения;</li>
 *   <li>обнаружение просроченных — запрос по (status, deadline_at) с индексом;</li>
 *   <li>захват на компенсацию — атомарный {@code claimForTimeoutCompensation} с условием
 *       по статусу и дедлайну; повторный захват вернёт 0 (защита от двойной компенсации,
 *       в т.ч. при нескольких инстансах приложения);</li>
 *   <li>успешно завершённая сага (COMPLETED/COMPENSATED/FAILED) не попадает в выборку и не
 *       захватывается (её статус не входит в AWAITING_RESPONSE);</li>
 *   <li>гонка «timeout vs успешный ответ» разрешается guarded-переходами в оркестраторе.</li>
 * </ul>
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class SagaInstanceTimeoutMonitor {

    private final SagaInstanceRepository sagaInstanceRepository;
    private final SagaOrchestrator sagaOrchestrator;
    private final SagaMetrics sagaMetrics;

    @PostConstruct
    void registerMetrics() {
        sagaMetrics.registerInProgressGauge(
                () -> sagaInstanceRepository.countByStateIn(SagaStatus.awaitingResponseStatuses()));
    }

    @Scheduled(fixedDelayString = "${saga.timeout-scan-interval-ms:30000}")
    public void scanOverdueSagas() {
        Instant now = Instant.now();
        List<SagaInstance> overdue = sagaInstanceRepository
                .findByStateInAndDeadlineAtBefore(SagaStatus.awaitingResponseStatuses(), now);

        if (overdue.isEmpty()) {
            return;
        }

        log.info("Timeout scan found {} overdue saga(s)", overdue.size());

        for (SagaInstance saga : overdue) {
            String reason = "Timeout waiting for step " + saga.getCurrentStep()
                    + " (deadline=" + saga.getDeadlineAt() + ")";

            int claimed = sagaInstanceRepository.claimForTimeoutCompensation(
                    saga.getId(), now, reason, SagaStatus.COMPENSATING, SagaStatus.awaitingResponseStatuses());

            if (claimed == 1) {
                sagaMetrics.timeoutTriggered();
                log.warn("Saga timeout triggered - sagaId={}, correlationId={}, step={}, state={}, deadline={}",
                        saga.getId(), saga.getCorrelationId(), saga.getCurrentStep(),
                        saga.getState(), saga.getDeadlineAt());
                sagaOrchestrator.compensateTimedOutSaga(saga.getId(), reason);
            } else {
                sagaMetrics.timeoutSkipped();
                log.info("Saga timeout skipped (already handled by another actor) - sagaId={}, correlationId={}",
                        saga.getId(), saga.getCorrelationId());
            }
        }
    }
}
