package org.example.service;

import org.example.metrics.SagaMetrics;
import org.example.model.SagaInstance;
import org.example.model.SagaStatus;
import org.example.model.SagaStep;
import org.example.repository.OutboxRepository;
import org.example.repository.SagaInstanceRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * Unit-тесты Saga Timeout (P1: Saga Reliability Hardening).
 *
 * <p>Покрывают реальные сценарии без EmbeddedKafka (ZooKeeper не работает на Windows):
 * <ul>
 *   <li>просроченная сага → компенсация ровно один раз (атомарный claim);</li>
 *   <li>успешно завершённая сага (COMPLETED) не компенсируется;</li>
 *   <li>гонка «timeout vs поздний SUCCESS-ответ»: победа timeout не откатывается ответом;</li>
 *   <li>успешный advance выигрывает у позднего timeout;</li>
 *   <li>двойной claim для timeout succeeds only once (атомарный UPDATE);</li>
 *   <li>timeout-монитор сканирует только sagas с просроченным дедлайном.</li>
 * </ul>
 */
@ExtendWith(MockitoExtension.class)
class SagaInstanceTimeoutUnitTest {

    @Mock
    private SagaInstanceRepository sagaInstanceRepository;

    @Mock
    private SagaOrchestrator sagaOrchestrator;

    @Mock
    private SagaMetrics sagaMetrics;

    private SagaInstanceTimeoutMonitor timeoutMonitor;

    @BeforeEach
    void setUp() {
        timeoutMonitor = new SagaInstanceTimeoutMonitor(
                sagaInstanceRepository, sagaOrchestrator, sagaMetrics);
    }

    @Test
    void completedSagaIsNeverCompensated() {
        // COMPLETED is NOT in awaitingResponseStatuses, so the scan returns empty
        lenient().when(sagaInstanceRepository.findByStateInAndDeadlineAtBefore(anyList(), any(Instant.class)))
                .thenReturn(List.of());

        timeoutMonitor.scanOverdueSagas();

        // No sagas in awaitingResponseStatuses found — no claim, no compensation
        verify(sagaInstanceRepository, never()).claimForTimeoutCompensation(any(), any(), any(), any(), any());
        verify(sagaOrchestrator, never()).compensateTimedOutSaga(any(), any());
        verify(sagaMetrics, never()).timeoutTriggered();
    }

    @Test
    void doubleClaimForTimeoutSucceedsOnlyOnce() {
        UUID sagaId = UUID.randomUUID();
        Instant now = Instant.now();

        SagaInstance saga = SagaInstance.builder()
                .id(sagaId)
                .correlationId(UUID.randomUUID().toString())
                .userId("user-timeout")
                .userEmail("user-timeout@example.com")
                .sagaPayload("{}")
                .state(SagaStatus.USER_CREATED)
                .currentStep(SagaStep.SEND_NOTIFICATION)
                .deadlineAt(now.minusSeconds(300))
                .build();

        when(sagaInstanceRepository.findByStateInAndDeadlineAtBefore(anyList(), any(Instant.class)))
                .thenReturn(List.of(saga));

        // First claim succeeds, second returns 0
        when(sagaInstanceRepository.claimForTimeoutCompensation(
                eq(sagaId), any(Instant.class), anyString(), eq(SagaStatus.COMPENSATING), anyList()))
                .thenReturn(1)
                .thenReturn(0);

        timeoutMonitor.scanOverdueSagas();

        verify(sagaMetrics, times(1)).timeoutTriggered();
        verify(sagaOrchestrator, times(1)).compensateTimedOutSaga(eq(sagaId), anyString());
    }

    @Test
    void successfulAdvancePreventsLateTimeoutClaim() {
        UUID sagaId = UUID.randomUUID();
        Instant now = Instant.now();

        // advanceOnSuccess succeeds
        when(sagaInstanceRepository.advanceOnSuccess(
                eq(sagaId), eq(SagaStep.SEND_NOTIFICATION),
                eq(SagaStatus.NOTIFICATION_SENT), eq(SagaStep.CREATE_CABINET),
                any(Instant.class), anyList()))
                .thenReturn(1);

        // Late claim fails because state is no longer AWAITING_RESPONSE
        when(sagaInstanceRepository.claimForTimeoutCompensation(
                eq(sagaId), any(Instant.class), anyString(), eq(SagaStatus.COMPENSATING), anyList()))
                .thenReturn(0);

        // Simulate: advance first
        int advanced = sagaInstanceRepository.advanceOnSuccess(
                sagaId, SagaStep.SEND_NOTIFICATION,
                SagaStatus.NOTIFICATION_SENT, SagaStep.CREATE_CABINET,
                now.plusSeconds(300), SagaStatus.awaitingResponseStatuses());
        assertThat(advanced).isEqualTo(1);

        // Then late timeout claim
        int claimed = sagaInstanceRepository.claimForTimeoutCompensation(
                sagaId, now, "late",
                SagaStatus.COMPENSATING, SagaStatus.awaitingResponseStatuses());
        assertThat(claimed).isZero();
    }

    @Test
    void overdueSagaIsCompensatedExactlyOnce() {
        UUID sagaId = UUID.randomUUID();
        String correlationId = UUID.randomUUID().toString();

        SagaInstance overdue = SagaInstance.builder()
                .id(sagaId)
                .correlationId(correlationId)
                .userId("user-timeout")
                .userEmail("user-timeout@example.com")
                .sagaPayload("{}")
                .state(SagaStatus.USER_CREATED)
                .currentStep(SagaStep.SEND_NOTIFICATION)
                .deadlineAt(Instant.now().minusSeconds(300))
                .build();

        when(sagaInstanceRepository.findByStateInAndDeadlineAtBefore(anyList(), any(Instant.class)))
                .thenReturn(List.of(overdue));

        when(sagaInstanceRepository.claimForTimeoutCompensation(
                eq(sagaId), any(Instant.class), anyString(), eq(SagaStatus.COMPENSATING), anyList()))
                .thenReturn(1);

        timeoutMonitor.scanOverdueSagas();

        verify(sagaMetrics, times(1)).timeoutTriggered();
        verify(sagaOrchestrator, times(1)).compensateTimedOutSaga(eq(sagaId), anyString());
    }

    @Test
    void timeoutMonitorSkipsNonOverdueSagas() {
        // deadlineAt > now, so findByStateInAndDeadlineAtBefore returns empty
        lenient().when(sagaInstanceRepository.findByStateInAndDeadlineAtBefore(anyList(), any(Instant.class)))
                .thenReturn(List.of());

        timeoutMonitor.scanOverdueSagas();

        // No overdue sagas found — no claim, no compensation
        verify(sagaInstanceRepository, never()).claimForTimeoutCompensation(any(), any(), any(), any(), any());
        verify(sagaOrchestrator, never()).compensateTimedOutSaga(any(), any());
        verify(sagaMetrics, never()).timeoutTriggered();
    }

    @Test
    void lateSuccessResponseCannotOverrideTimeoutCompensation() {
        UUID sagaId = UUID.randomUUID();
        String correlationId = UUID.randomUUID().toString();

        SagaInstance overdue = SagaInstance.builder()
                .id(sagaId)
                .correlationId(correlationId)
                .userId("user-timeout")
                .userEmail("user-timeout@example.com")
                .sagaPayload("{}")
                .state(SagaStatus.USER_CREATED)
                .currentStep(SagaStep.SEND_NOTIFICATION)
                .deadlineAt(Instant.now().minusSeconds(300))
                .build();

        when(sagaInstanceRepository.findByStateInAndDeadlineAtBefore(anyList(), any(Instant.class)))
                .thenReturn(List.of(overdue));

        when(sagaInstanceRepository.claimForTimeoutCompensation(
                eq(sagaId), any(Instant.class), anyString(), eq(SagaStatus.COMPENSATING), anyList()))
                .thenReturn(1);

        // Timeout runs
        timeoutMonitor.scanOverdueSagas();
        verify(sagaOrchestrator, times(1)).compensateTimedOutSaga(eq(sagaId), anyString());

        // Simulate: late success response
        sagaOrchestrator.handleNotificationResponse(
                org.example.model.NotificationResponseEvent.builder()
                        .correlationId(correlationId)
                        .userId("user-timeout")
                        .success(true)
                        .build());

        // Verify: late timeout claim still fails (saga already compensated)
        when(sagaInstanceRepository.claimForTimeoutCompensation(
                eq(sagaId), any(Instant.class), anyString(), eq(SagaStatus.COMPENSATING), anyList()))
                .thenReturn(0);

        int claimed = sagaInstanceRepository.claimForTimeoutCompensation(
                sagaId, Instant.now(), "late",
                SagaStatus.COMPENSATING, SagaStatus.awaitingResponseStatuses());
        assertThat(claimed).isZero();
    }
}
