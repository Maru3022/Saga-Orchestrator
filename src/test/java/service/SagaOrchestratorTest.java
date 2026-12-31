package service;

import org.example.config.SagaTopicsProperties;
import org.example.model.SagaEvent;
import org.example.model.SagaState;
import org.example.repository.SagaStateRepository;
import org.example.service.SagaOrchestrator;
import org.example.service.handlers.StepHandler;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class SagaOrchestratorTest {

    private SagaStateRepository repository;
    private StepHandler stepHandler1;
    private StepHandler stepHandler2;
    private SagaOrchestrator orchestrator;

    @BeforeEach
    void setUp() {
        repository = mock(SagaStateRepository.class);
        stepHandler1 = mock(StepHandler.class);
        stepHandler2 = mock(StepHandler.class);
        var sagaTopicsProperties = mock(SagaTopicsProperties.class);

        when(stepHandler1.getStepName()).thenReturn("TRAINS");
        when(stepHandler2.getStepName()).thenReturn("NUTRITION");
        when(stepHandler1.requiresRollbackAcknowledgement()).thenReturn(true);
        when(stepHandler2.requiresRollbackAcknowledgement()).thenReturn(true);

        var sagaInstanceRepository = mock(org.example.repository.SagaInstanceRepository.class);
        var kafkaTemplate = mock(org.springframework.kafka.core.KafkaTemplate.class);
        var objectMapper = mock(com.fasterxml.jackson.databind.ObjectMapper.class);

        orchestrator = new SagaOrchestrator(sagaInstanceRepository, repository, kafkaTemplate, objectMapper,
            List.of(stepHandler1, stepHandler2), sagaTopicsProperties,
            mock(org.springframework.transaction.PlatformTransactionManager.class));
    }

    @Test
    void lastSuccessfulStepCompletesSaga() {
        SagaState state = new SagaState("saga-type", Map.of());
        state.setCurrentStep("NUTRITION");
        when(repository.findById(state.getSagaId())).thenReturn(Optional.of(state));
        orchestrator.handleEvent(new SagaEvent(state.getSagaId(), "NUTRITION", "SUCCESS", Map.of()));
        org.junit.jupiter.api.Assertions.assertEquals(SagaState.STATUS_COMPLETED, state.getStatus());
        verify(repository).save(state);
        verify(stepHandler1, never()).processForward(any());
        verify(stepHandler2, never()).processForward(any());
    }

    @Test
    void staleSuccessDoesNotRepeatNextStep() {
        SagaState state = new SagaState("saga-type", Map.of());
        state.setCurrentStep("NUTRITION");
        when(repository.findById(state.getSagaId())).thenReturn(Optional.of(state));
        orchestrator.handleEvent(new SagaEvent(state.getSagaId(), "TRAINS", "SUCCESS", Map.of()));
        verify(stepHandler2, never()).processForward(any());
        verify(repository, never()).save(any());
    }

    @Test
    void testStartSaga() {
        orchestrator.startSaga("saga-type", Map.of("key", "value"));
        verify(repository, atLeastOnce()).save(any(SagaState.class));
        verify(stepHandler1, times(1)).processForward(any(SagaEvent.class));
    }

    @Test
    void testHandleEvent_Success() {
        SagaState state = new SagaState("saga-type", Map.of("key", "value"));
        state.setSagaId("saga-1");
        state.setCurrentStep("TRAINS");
        state.setStatus(SagaState.STATUS_IN_PROGRESS);

        when(repository.findById("saga-1")).thenReturn(Optional.of(state));

        SagaEvent event = new SagaEvent("saga-1", "TRAINS", "SUCCESS", Map.of("key", "value"));
        orchestrator.handleEvent(event);

        var inOrder = inOrder(repository, stepHandler2);
        inOrder.verify(repository).save(argThat(saved -> saved == state
                && "NUTRITION".equals(saved.getCurrentStep())
                && Map.of("key", "value").equals(saved.getPayload())));
        inOrder.verify(stepHandler2).processForward(argThat(next ->
                "NUTRITION".equals(next.getStepName())
                        && "START".equals(next.getStatus())
                        && Map.of("key", "value").equals(next.getData())));
    }

    @Test
    void nextStepReceivesOriginalPayloadMergedWithPreviousStepResult() {
        SagaState state = new SagaState("saga-type", Map.of("userId", "user-1", "email", "user@example.com"));
        state.setSagaId("saga-merge");
        state.setCurrentStep("TRAINS");
        state.setStatus(SagaState.STATUS_IN_PROGRESS);
        when(repository.findById("saga-merge")).thenReturn(Optional.of(state));

        SagaEvent response = new SagaEvent("saga-merge", "TRAINS", "SUCCESS",
                Map.of("trainId", 42L, "created", true));
        orchestrator.handleEvent(response);

        verify(stepHandler2).processForward(argThat(next ->
                "NUTRITION".equals(next.getStepName())
                        && "user-1".equals(next.getData().get("userId"))
                        && "user@example.com".equals(next.getData().get("email"))
                        && Long.valueOf(42L).equals(next.getData().get("trainId"))
                        && Boolean.TRUE.equals(next.getData().get("created"))));
        org.junit.jupiter.api.Assertions.assertEquals("NUTRITION", state.getCurrentStep());
        org.junit.jupiter.api.Assertions.assertEquals("user-1", state.getPayload().get("userId"));
        org.junit.jupiter.api.Assertions.assertEquals(42L, state.getPayload().get("trainId"));
    }

    @Test
    void compensationWaitsForEachRollbackAcknowledgementBeforeCompleting() {
        SagaState state = new SagaState("saga-type", Map.of("key", "value"));
        state.setSagaId("saga-1");
        state.setCurrentStep("NUTRITION");
        state.setStatus(SagaState.STATUS_IN_PROGRESS);

        when(repository.findById("saga-1")).thenReturn(Optional.of(state));
        when(repository.tryLock("saga-1")).thenReturn(Optional.of("lock-token"));

        orchestrator.handleEvent(new SagaEvent("saga-1", "NUTRITION", "FAILED", Map.of("key", "value")));

        org.junit.jupiter.api.Assertions.assertEquals(SagaState.STATUS_COMPENSATING, state.getStatus());
        org.junit.jupiter.api.Assertions.assertEquals(List.of("NUTRITION", "TRAINS"), state.getCompensationPending());
        verify(stepHandler2).processRollback(argThat(event -> "NUTRITION".equals(event.getStepName())));
        org.junit.jupiter.api.Assertions.assertEquals(1, state.getCompensationAttempts());
        verify(stepHandler1, never()).processRollback(any());

        orchestrator.handleEvent(new SagaEvent("saga-1", "NUTRITION", "ROLLBACK", Map.of()));
        org.junit.jupiter.api.Assertions.assertEquals(SagaState.STATUS_COMPENSATING, state.getStatus());
        org.junit.jupiter.api.Assertions.assertEquals(List.of("TRAINS"), state.getCompensationPending());
        verify(stepHandler1).processRollback(argThat(event -> "TRAINS".equals(event.getStepName())));

        orchestrator.handleEvent(new SagaEvent("saga-1", "TRAINS", "ROLLBACK", Map.of()));
        org.junit.jupiter.api.Assertions.assertEquals(SagaState.STATUS_FAILED, state.getStatus());
        org.junit.jupiter.api.Assertions.assertTrue(state.getCompensationPending().isEmpty());
        verify(repository, times(3)).unlock("saga-1", "lock-token");
    }

    @Test
    void nonCompensatableNotificationSideEffectDoesNotBlockRemainingSagaCompensation() {
        SagaState state = new SagaState("saga-type", Map.of());
        state.setSagaId("saga-notification");
        state.setCurrentStep("NOTIFICATION");
        state.setStatus(SagaState.STATUS_COMPENSATING);
        state.setCompensationPending(List.of("NOTIFICATION"));
        when(repository.findById("saga-notification")).thenReturn(Optional.of(state));
        when(repository.tryLock("saga-notification")).thenReturn(Optional.of("lock-token"));

        SagaEvent response = new SagaEvent("saga-notification", "NOTIFICATION", "FAILED", Map.of());
        response.setErrorCode("NON_COMPENSATABLE");
        orchestrator.handleEvent(response);

        org.junit.jupiter.api.Assertions.assertEquals(SagaState.STATUS_FAILED, state.getStatus());
        org.junit.jupiter.api.Assertions.assertTrue(state.getCompensationPending().isEmpty());
        org.junit.jupiter.api.Assertions.assertTrue(state.getFailureReason().contains("Non-compensatable"));
    }


    @Test
    void failedCompensationIsPersistedAndRetriedAfterBackoff() {
        SagaState state = new SagaState("saga-type", Map.of());
        state.setSagaId("saga-retry");
        state.setCurrentStep("NUTRITION");
        state.setStatus(SagaState.STATUS_COMPENSATING);
        state.setCompensationPending(List.of("NUTRITION", "TRAINS"));
        state.setCompensationAttempts(1);
        when(repository.findById("saga-retry")).thenReturn(Optional.of(state));
        when(repository.tryLock("saga-retry")).thenReturn(Optional.of("lock-token"));

        SagaEvent failure = new SagaEvent("saga-retry", "NUTRITION", "FAILED", Map.of());
        failure.setErrorCode("REMOTE_SERVICE_UNAVAILABLE");
        orchestrator.handleEvent(failure);

        org.junit.jupiter.api.Assertions.assertEquals(SagaState.STATUS_COMPENSATING, state.getStatus());
        org.junit.jupiter.api.Assertions.assertEquals(List.of("NUTRITION", "TRAINS"), state.getCompensationPending());
        org.junit.jupiter.api.Assertions.assertEquals("Compensation failed at step NUTRITION (REMOTE_SERVICE_UNAVAILABLE)",
                state.getLastCompensationError());
        verify(repository).save(state);
        verify(stepHandler2, never()).processRollback(any());

        orchestrator.resumeCompensation(state);

        org.junit.jupiter.api.Assertions.assertEquals(2, state.getCompensationAttempts());
        verify(stepHandler2).processRollback(argThat(event -> "NUTRITION".equals(event.getStepName())));
    }

    @Test
    void failedCompensationBecomesTerminalAfterAttemptBudgetIsExhausted() {
        SagaState state = new SagaState("saga-type", Map.of());
        state.setSagaId("saga-exhausted");
        state.setCurrentStep("NUTRITION");
        state.setStatus(SagaState.STATUS_COMPENSATING);
        state.setCompensationPending(List.of("NUTRITION", "TRAINS"));
        state.setCompensationAttempts(5);
        when(repository.findById("saga-exhausted")).thenReturn(Optional.of(state));
        when(repository.tryLock("saga-exhausted")).thenReturn(Optional.of("lock-token"));

        SagaEvent failure = new SagaEvent("saga-exhausted", "NUTRITION", "FAILED", Map.of());
        failure.setErrorCode("REMOTE_SERVICE_UNAVAILABLE");
        orchestrator.handleEvent(failure);

        org.junit.jupiter.api.Assertions.assertEquals(SagaState.STATUS_FAILED, state.getStatus());
        org.junit.jupiter.api.Assertions.assertEquals(List.of("NUTRITION", "TRAINS"), state.getCompensationPending());
        org.junit.jupiter.api.Assertions.assertTrue(state.getFailureReason().contains("attempts exhausted"));
        verify(repository).save(state);
        verify(stepHandler2, never()).processRollback(any());
        verify(stepHandler1, never()).processRollback(any());
    }

    @Test
    void redisTimeoutCompensatesInReverseOrderAndWaitsForAcknowledgements() {
        SagaState state = new SagaState("saga-type", Map.of());
        state.setSagaId("saga-2");
        state.setCurrentStep("NUTRITION");
        when(repository.findById("saga-2")).thenReturn(Optional.of(state));
        when(repository.tryLock("saga-2")).thenReturn(Optional.of("lock-token"));

        orchestrator.failAndRollback(state, "timeout");

        verify(stepHandler2).processRollback(any(SagaEvent.class));
        verify(stepHandler1, never()).processRollback(any());
        org.junit.jupiter.api.Assertions.assertEquals(SagaState.STATUS_COMPENSATING, state.getStatus());

        orchestrator.handleEvent(new SagaEvent("saga-2", "NUTRITION", "ROLLBACK", Map.of()));
        verify(stepHandler1).processRollback(any(SagaEvent.class));
        org.junit.jupiter.api.Assertions.assertEquals(SagaState.STATUS_COMPENSATING, state.getStatus());

        orchestrator.handleEvent(new SagaEvent("saga-2", "TRAINS", "ROLLBACK", Map.of()));
        org.junit.jupiter.api.Assertions.assertEquals(SagaState.STATUS_FAILED, state.getStatus());
    }

    @Test
    void redisTimeoutSkippedWhenAnotherInstanceHoldsLock() {
        SagaState state = new SagaState("saga-type", Map.of());
        state.setSagaId("saga-3");
        state.setCurrentStep("NUTRITION");
        when(repository.findById("saga-3")).thenReturn(Optional.of(state));
        when(repository.tryLock("saga-3")).thenReturn(Optional.empty());

        orchestrator.failAndRollback(state, "timeout");

        verify(stepHandler1, never()).processRollback(any());
        verify(stepHandler2, never()).processRollback(any());
        org.junit.jupiter.api.Assertions.assertEquals(SagaState.STATUS_IN_PROGRESS, state.getStatus());
    }

    @Test
    void redisTimeoutSkippedWhenStateChangedSinceObserved() {
        SagaState observed = new SagaState("saga-type", Map.of());
        observed.setSagaId("saga-4");
        observed.setCurrentStep("TRAINS");
        observed.setUpdatedAt(1000L);
        SagaState current = new SagaState("saga-type", Map.of());
        current.setSagaId("saga-4");
        current.setCurrentStep("NUTRITION");
        current.setUpdatedAt(2000L);
        when(repository.findById("saga-4")).thenReturn(Optional.of(current));
        when(repository.tryLock("saga-4")).thenReturn(Optional.of("lock-token"));

        orchestrator.failAndRollback(observed, "timeout");

        verify(stepHandler1, never()).processRollback(any());
        verify(stepHandler2, never()).processRollback(any());
        org.junit.jupiter.api.Assertions.assertEquals(SagaState.STATUS_IN_PROGRESS, current.getStatus());
        verify(repository).unlock("saga-4", "lock-token");
    }

    @Test
    void redisInterruptedCompensationIsResumedFromPersistedPendingStep() {
        SagaState state = new SagaState("saga-type", Map.of());
        state.setSagaId("saga-5");
        state.setCurrentStep("NUTRITION");
        state.setStatus(SagaState.STATUS_COMPENSATING);
        state.setCompensationPending(List.of("NUTRITION", "TRAINS"));
        when(repository.findById("saga-5")).thenReturn(Optional.of(state));
        when(repository.tryLock("saga-5")).thenReturn(Optional.of("lock-token"));

        orchestrator.failAndRollback(state, "timeout");

        verify(stepHandler2).processRollback(argThat(event -> "NUTRITION".equals(event.getStepName())));
        verify(stepHandler1, never()).processRollback(any());
        org.junit.jupiter.api.Assertions.assertEquals(SagaState.STATUS_COMPENSATING, state.getStatus());
        org.junit.jupiter.api.Assertions.assertEquals(List.of("NUTRITION", "TRAINS"), state.getCompensationPending());
    }

    @Test
    void failedEventStepAndDataArePersistedForResume() {
        SagaState state = new SagaState("saga-type", Map.of("key", "request", "programId", "p-1"));
        state.setSagaId("saga-6");
        state.setCurrentStep("NUTRITION");
        when(repository.findById("saga-6")).thenReturn(Optional.of(state));
        when(repository.tryLock("saga-6")).thenReturn(Optional.of("lock-token"));
        doThrow(new IllegalStateException("crash")).when(stepHandler2).processRollback(any());

        org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class, () ->
                orchestrator.handleEvent(new SagaEvent("saga-6", "NUTRITION", "FAILED", Map.of("key", "response"))));

        org.junit.jupiter.api.Assertions.assertEquals(SagaState.STATUS_COMPENSATING, state.getStatus());
        org.junit.jupiter.api.Assertions.assertEquals("NUTRITION", state.getCurrentStep());
        org.junit.jupiter.api.Assertions.assertEquals(Map.of("key", "response", "programId", "p-1"), state.getPayload());
        verify(stepHandler2).processRollback(org.mockito.ArgumentMatchers.argThat(e ->
                "NUTRITION".equals(e.getStepName())
                        && Map.of("key", "response", "programId", "p-1").equals(e.getData())));
        verify(stepHandler1, never()).processRollback(any());
        verify(repository).unlock("saga-6", "lock-token");
    }
}
