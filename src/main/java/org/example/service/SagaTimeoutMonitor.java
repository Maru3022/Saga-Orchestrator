package org.example.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.model.SagaState;
import org.example.repository.SagaInstanceRepository;
import org.example.repository.SagaStateRepository;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.data.domain.PageRequest;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Component
@RequiredArgsConstructor
@Slf4j
public class SagaTimeoutMonitor {

    private final SagaStateRepository sagaStateRepository;
    private final SagaInstanceRepository sagaInstanceRepository;
    private final SagaOrchestrator sagaOrchestrator;

    @Value("${saga.timeout-ms:60000}")
    private long timeoutMs = 60000;

    @Value("${saga.timeout-batch-size:100}")
    private int batchSize = 100;

    @Value("${saga.compensation.retry-delay-ms:30000}")
    private long compensationRetryDelayMs = 30000;

    @Scheduled(fixedDelayString = "${saga.timeout-check-interval-ms:30000}",
            initialDelayString = "${saga.timeout-check-initial-delay-ms:30000}")
    public void checkStuckSagas() {
        checkDueSagaInstances();
        try {
            checkStuckSagaStates();
        } catch (Exception e) {
            log.error("Failed to check Redis saga states for timeout", e);
        }
    }

    /**
     * Handles PostgreSQL sagas whose deadline passed: active sagas time out, COMPENSATING sagas
     * (crashed instance, expired lease or scheduled retry) resume their pending compensation.
     */
    public void checkDueSagaInstances() {
        List<UUID> dueIds;
        try {
            dueIds = sagaInstanceRepository.findDueSagaIds(Instant.now(), SagaOrchestrator.TERMINAL_STATES,
                    PageRequest.of(0, batchSize));
        } catch (Exception e) {
            log.error("Failed to load due sagas", e);
            return;
        }
        for (UUID sagaId : dueIds) {
            try {
                if (!sagaOrchestrator.handleTimeout(sagaId)) {
                    sagaOrchestrator.resumeCompensation(sagaId);
                }
            } catch (OptimisticLockingFailureException e) {
                log.info("Saga {} was concurrently updated, skipping timeout handling", sagaId);
            } catch (Exception e) {
                log.error("Failed to process due saga {}", sagaId, e);
            }
        }
    }

    void checkStuckSagaStates() {
        for (SagaState state : sagaStateRepository.findAllUnfinished()) {
            long age = System.currentTimeMillis() - state.getUpdatedAt();
            if (SagaState.STATUS_COMPENSATING.equals(state.getStatus())) {
                if (age >= compensationRetryDelayMs) {
                    log.warn("Retrying pending compensation - sagaId={}, step={}, ageMs={}, attempt={}",
                            state.getSagaId(), state.getCurrentStep(), age, state.getCompensationAttempts());
                    sagaOrchestrator.resumeCompensation(state);
                }
            } else if (age >= timeoutMs) {
                log.warn("Saga {} stuck in {} at step {} ({} ms), triggering compensation",
                        state.getSagaId(), state.getStatus(), state.getCurrentStep(), age);
                sagaOrchestrator.failAndRollback(state, "Timeout waiting for step " + state.getCurrentStep());
            }
        }
    }
}
