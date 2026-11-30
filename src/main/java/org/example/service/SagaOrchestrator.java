package org.example.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.config.SagaTopicsProperties;
import org.example.metrics.SagaMetrics;
import org.example.model.*;
import org.example.repository.OutboxRepository;
import org.example.repository.SagaInstanceRepository;
import org.example.repository.SagaStateRepository;
import org.example.service.handlers.StepHandler;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class SagaOrchestrator {

    public static final String SAGA_TYPE = "CREATE_PROGRAM";

    private final SagaInstanceRepository sagaInstanceRepository;
    private final SagaStateRepository sagaStateRepository;
    private final OutboxRepository outboxRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final List<StepHandler> stepHandlers;
    private final SagaTopicsProperties topics;
    private final SagaMetrics sagaMetrics;

    /** Глобальный таймаут ожидания ответа на шаг (дедлайн саги). */
    @Value("${saga.timeout-ms:120000}")
    private long stepTimeoutMs;

    // ---------------------------------------------------------------------------------------------
    // DB-backed saga (SagaInstance) — путь user.created
    // ---------------------------------------------------------------------------------------------

    @Transactional
    public void startSaga(UserCreatedEvent event) {
        String correlationId = event.getCorrelationId();

        log.info("Starting saga - correlationId={}, userId={}", correlationId, event.getUserId());

        // Idempotency check
        if (sagaInstanceRepository.existsByCorrelationId(correlationId)) {
            log.warn("Saga already exists for correlationId={}, ignoring duplicate", correlationId);
            return;
        }

        Instant deadline = Instant.now().plusMillis(stepTimeoutMs);

        // Create SagaInstance уже в ожидающем статусе с дедлайном: если ответа не будет,
        // timeout-монитор подхватит экземпляр после рестарта (дедлайн хранится в БД).
        SagaInstance sagaInstance = SagaInstance.builder()
                .id(UUID.randomUUID())
                .correlationId(correlationId)
                .userId(event.getUserId())
                .userEmail(event.getEmail())
                .state(SagaStatus.USER_CREATED)
                .currentStep(SagaStep.SEND_NOTIFICATION)
                .deadlineAt(deadline)
                .retryCount(0)
                .maxRetries(3)
                .build();

        try {
            String payload = objectMapper.writeValueAsString(event);
            sagaInstance.setSagaPayload(payload);
        } catch (Exception e) {
            log.error("Failed to serialize saga payload - correlationId={}", correlationId, e);
            sagaInstance.setErrorMessage("Failed to serialize payload: " + e.getMessage());
        }

        sagaInstance = sagaInstanceRepository.save(sagaInstance);

        log.info("Saga instance created - correlationId={}, sagaId={}, state={}, deadlineAt={}",
                correlationId, sagaInstance.getId(), sagaInstance.getState(), sagaInstance.getDeadlineAt());

        sendNotificationRequest(sagaInstance, event);
    }

    @Transactional
    public SagaState startSaga(String sagaType, Map<String, Object> payload) {
        return startSaga(sagaType, payload, null);
    }

    @Transactional
    public SagaState startSaga(String sagaType, Map<String, Object> payload, String ownerId) {
        SagaState state = new SagaState(sagaType, payload);
        state.setOwnerId(ownerId);
        if (!stepHandlers.isEmpty()) {
            String firstStep = stepHandlers.get(0).getStepName();
            state.setCurrentStep(firstStep);
        }
        sagaStateRepository.save(state);

        if (!stepHandlers.isEmpty()) {
            StepHandler firstHandler = stepHandlers.get(0);
            firstHandler.processForward(new SagaEvent(state.getSagaId(), state.getCurrentStep(), "START", payload));
        }

        return state;
    }

    public void handleEvent(SagaEvent sagaEvent) {
        SagaState state = sagaStateRepository.findById(sagaEvent.getSagaId()).orElse(null);
        if (state == null) {
            log.error("Saga state not found - sagaId={}", sagaEvent.getSagaId());
            return;
        }

        if (!SagaState.STATUS_IN_PROGRESS.equals(state.getStatus())) {
            log.warn("Ignoring saga event for non-active state - sagaId={}, status={}",
                    sagaEvent.getSagaId(), state.getStatus());
            return;
        }

        if ("SUCCESS".equals(sagaEvent.getStatus())) {
            if (!java.util.Objects.equals(state.getCurrentStep(), sagaEvent.getStepName())) {
                return;
            }
            findNextHandler(sagaEvent.getStepName())
                    .ifPresentOrElse(handler -> {
                        handler.processForward(sagaEvent);
                        state.setCurrentStep(handler.getStepName());
                        sagaStateRepository.save(state);
                    }, () -> {
                        state.setStatus(SagaState.STATUS_COMPLETED);
                        sagaStateRepository.save(state);
                    });
        } else if ("FAILED".equals(sagaEvent.getStatus())) {
            rollbackFailedStep(sagaEvent.getStepName(), sagaEvent);
        } else {
            log.warn("Unhandled saga event status - sagaId={}, status={}",
                    sagaEvent.getSagaId(), sagaEvent.getStatus());
        }
    }

    private Optional<StepHandler> findNextHandler(String currentStep) {
        for (int i = 0; i < stepHandlers.size(); i++) {
            if (stepHandlers.get(i).getStepName().equals(currentStep) && i + 1 < stepHandlers.size()) {
                return Optional.of(stepHandlers.get(i + 1));
            }
        }
        return Optional.empty();
    }

    private void rollbackFailedStep(String failedStep, SagaEvent sagaEvent) {
        int failedIndex = -1;
        for (int i = 0; i < stepHandlers.size(); i++) {
            if (stepHandlers.get(i).getStepName().equals(failedStep)) {
                failedIndex = i;
                break;
            }
        }

        if (failedIndex == -1) {
            log.warn("No handler found for failed step - sagaId={}, step={}", sagaEvent.getSagaId(), failedStep);
            return;
        }

        for (int i = failedIndex; i >= 0; i--) {
            stepHandlers.get(i).processRollback(sagaEvent);
        }
    }

    /**
     * Redis-путь: сага «зависла» (timeout). Раньше метод только помечал FAILED и НЕ выполнял
     * компенсацию. Теперь: атомарно помечаем COMPENSATING (защита от повторного запуска) и
     * реально откатываем уже выполненные шаги в обратном порядке.
     */
    public void failAndRollback(SagaState state, String reason) {
        if (state == null) {
            return;
        }
        if (!SagaState.STATUS_IN_PROGRESS.equals(state.getStatus())) {
            log.warn("Skip rollback: saga {} not IN_PROGRESS (status={})",
                    state.getSagaId(), state.getStatus());
            return;
        }
        log.warn("Saga {} timed out at step {}: {} - rolling back",
                state.getSagaId(), state.getCurrentStep(), reason);

        state.setStatus(SagaState.STATUS_COMPENSATING);
        state.setFailureReason(reason);
        sagaStateRepository.save(state);

        rollbackFailedStep(state.getCurrentStep(),
                new SagaEvent(state.getSagaId(), state.getCurrentStep(), "FAILED", state.getPayload()));

        state.setStatus(SagaState.STATUS_FAILED);
        sagaStateRepository.save(state);
    }

    private void saveToOutbox(SagaInstance sagaInstance, String topic, Object payload) {
        try {
            String jsonPayload = objectMapper.writeValueAsString(payload);
            OutboxEvent event = OutboxEvent.builder()
                    .sagaId(sagaInstance.getId())
                    .correlationId(sagaInstance.getCorrelationId())
                    .eventType(sagaInstance.getCurrentStep().name())
                    .topic(topic)
                    .payload(jsonPayload)
                    .status(OutboxEvent.OutboxStatus.PENDING)
                    .build();
            outboxRepository.save(event);
            log.info("Saved outbox event - correlationId={}, topic={}, step={}",
                    sagaInstance.getCorrelationId(), topic, sagaInstance.getCurrentStep());
        } catch (Exception e) {
            log.error("Failed to save outbox event - correlationId={}", sagaInstance.getCorrelationId(), e);
            throw new RuntimeException("Failed to save outbox event", e);
        }
    }

    private void sendNotificationRequest(SagaInstance sagaInstance, UserCreatedEvent event) {
        saveToOutbox(sagaInstance, topics.getNotificationSend(), event);
    }

    @Transactional
    public void handleNotificationResponse(NotificationResponseEvent event) {
        String correlationId = event.getCorrelationId();

        log.info("Handling notification response - correlationId={}, success={}, userId={}",
                correlationId, event.isSuccess(), event.getUserId());

        SagaInstance sagaInstance = sagaInstanceRepository.findByCorrelationId(correlationId).orElse(null);
        if (sagaInstance == null) {
            log.error("Saga instance not found - correlationId={}", correlationId);
            return;
        }

        if (event.isSuccess()) {
            Instant deadline = Instant.now().plusMillis(stepTimeoutMs);
            int rows = sagaInstanceRepository.advanceOnSuccess(
                    sagaInstance.getId(), SagaStep.SEND_NOTIFICATION,
                    SagaStatus.NOTIFICATION_SENT, SagaStep.CREATE_CABINET, deadline,
                    SagaStatus.awaitingResponseStatuses());
            if (rows == 0) {
                log.warn("Notification response lost race / duplicate - skipped - correlationId={}, state={}",
                        correlationId, sagaInstance.getState());
                sagaMetrics.responseRaceSkipped();
                return;
            }
            sagaInstance.setState(SagaStatus.NOTIFICATION_SENT);
            sagaInstance.setCurrentStep(SagaStep.CREATE_CABINET);
            sagaInstance.setDeadlineAt(deadline);
            log.info("Notification sent successfully - correlationId={}, moving to next step", correlationId);
            sendCabinetRequest(sagaInstance);
        } else {
            log.warn("Notification failed - correlationId={}, error={}", correlationId, event.getErrorMessage());
            int rows = sagaInstanceRepository.markStepFailed(
                    sagaInstance.getId(), SagaStep.SEND_NOTIFICATION,
                    SagaStatus.NOTIFICATION_FAILED, SagaStatus.awaitingResponseStatuses());
            if (rows == 0) {
                log.warn("Notification failure lost race / duplicate - skipped - correlationId={}", correlationId);
                sagaMetrics.responseRaceSkipped();
                return;
            }
            sagaInstance.setState(SagaStatus.NOTIFICATION_FAILED);
            sagaInstance.setDeadlineAt(null);
            handleFailure(sagaInstance, event.getErrorMessage());
        }
    }

    private void sendCabinetRequest(SagaInstance sagaInstance) {
        try {
            UserCreatedEvent event = objectMapper.readValue(sagaInstance.getSagaPayload(), UserCreatedEvent.class);
            saveToOutbox(sagaInstance, topics.getCabinetCreate(), event);
        } catch (Exception e) {
            log.error("Failed to prepare cabinet request - correlationId={}", sagaInstance.getCorrelationId(), e);
            handleFailure(sagaInstance, "Failed to prepare cabinet request: " + e.getMessage());
        }
    }

    @Transactional
    public void handleCabinetResponse(CabinetResponseEvent event) {
        String correlationId = event.getCorrelationId();

        log.info("Handling cabinet response - correlationId={}, success={}, userId={}",
                correlationId, event.isSuccess(), event.getUserId());

        SagaInstance sagaInstance = sagaInstanceRepository.findByCorrelationId(correlationId).orElse(null);
        if (sagaInstance == null) {
            log.error("Saga instance not found - correlationId={}", correlationId);
            return;
        }

        if (event.isSuccess()) {
            Instant deadline = Instant.now().plusMillis(stepTimeoutMs);
            int rows = sagaInstanceRepository.advanceOnSuccess(
                    sagaInstance.getId(), SagaStep.CREATE_CABINET,
                    SagaStatus.CABINET_CREATED, SagaStep.CALCULATE_NUTRITION, deadline,
                    SagaStatus.awaitingResponseStatuses());
            if (rows == 0) {
                log.warn("Cabinet response lost race / duplicate - skipped - correlationId={}, state={}",
                        correlationId, sagaInstance.getState());
                sagaMetrics.responseRaceSkipped();
                return;
            }
            sagaInstance.setState(SagaStatus.CABINET_CREATED);
            sagaInstance.setCurrentStep(SagaStep.CALCULATE_NUTRITION);
            sagaInstance.setDeadlineAt(deadline);
            log.info("Cabinet created successfully - correlationId={}, cabinetId={}, moving to next step",
                    correlationId, event.getCabinetId());
            sendNutritionRequest(sagaInstance);
        } else {
            log.warn("Cabinet creation failed - correlationId={}, error={}", correlationId, event.getErrorMessage());
            int rows = sagaInstanceRepository.markStepFailed(
                    sagaInstance.getId(), SagaStep.CREATE_CABINET,
                    SagaStatus.CABINET_FAILED, SagaStatus.awaitingResponseStatuses());
            if (rows == 0) {
                log.warn("Cabinet failure lost race / duplicate - skipped - correlationId={}", correlationId);
                sagaMetrics.responseRaceSkipped();
                return;
            }
            sagaInstance.setState(SagaStatus.CABINET_FAILED);
            sagaInstance.setDeadlineAt(null);
            handleFailure(sagaInstance, event.getErrorMessage());
        }
    }

    private void sendNutritionRequest(SagaInstance sagaInstance) {
        try {
            UserCreatedEvent event = objectMapper.readValue(sagaInstance.getSagaPayload(), UserCreatedEvent.class);
            saveToOutbox(sagaInstance, topics.getNutritionCalculate(), event);
        } catch (Exception e) {
            log.error("Failed to prepare nutrition request - correlationId={}", sagaInstance.getCorrelationId(), e);
            handleFailure(sagaInstance, "Failed to prepare nutrition request: " + e.getMessage());
        }
    }

    @Transactional
    public void handleNutritionResponse(NutritionResponseEvent event) {
        String correlationId = event.getCorrelationId();

        log.info("Handling nutrition response - correlationId={}, success={}, userId={}",
                correlationId, event.isSuccess(), event.getUserId());

        SagaInstance sagaInstance = sagaInstanceRepository.findByCorrelationId(correlationId).orElse(null);
        if (sagaInstance == null) {
            log.error("Saga instance not found - correlationId={}", correlationId);
            return;
        }

        if (event.isSuccess()) {
            Instant completedAt = Instant.now();
            int rows = sagaInstanceRepository.markCompleted(
                    sagaInstance.getId(), SagaStep.CALCULATE_NUTRITION,
                    SagaStatus.COMPLETED, completedAt, SagaStatus.awaitingResponseStatuses());
            if (rows == 0) {
                log.warn("Nutrition response lost race / duplicate - skipped - correlationId={}, state={}",
                        correlationId, sagaInstance.getState());
                sagaMetrics.responseRaceSkipped();
                return;
            }
            sagaInstance.setState(SagaStatus.COMPLETED);
            sagaInstance.setCompletedAt(completedAt);
            sagaInstance.setDeadlineAt(null);
            log.info("Saga completed successfully - correlationId={}, completedAt={}", correlationId, completedAt);
        } else {
            log.warn("Nutrition calculation failed - correlationId={}, error={}", correlationId, event.getErrorMessage());
            int rows = sagaInstanceRepository.markStepFailed(
                    sagaInstance.getId(), SagaStep.CALCULATE_NUTRITION,
                    SagaStatus.NUTRITION_FAILED, SagaStatus.awaitingResponseStatuses());
            if (rows == 0) {
                log.warn("Nutrition failure lost race / duplicate - skipped - correlationId={}", correlationId);
                sagaMetrics.responseRaceSkipped();
                return;
            }
            sagaInstance.setState(SagaStatus.NUTRITION_FAILED);
            sagaInstance.setDeadlineAt(null);
            handleFailure(sagaInstance, event.getErrorMessage());
        }
    }

    @Transactional
    public void handleFailure(SagaInstance sagaInstance, String errorMessage) {
        String correlationId = sagaInstance.getCorrelationId();
        int retryCount = sagaInstance.getRetryCount() == null ? 0 : sagaInstance.getRetryCount();

        log.warn("Handling saga failure - correlationId={}, currentStep={}, retryCount={}, error={}",
                correlationId, sagaInstance.getCurrentStep(), retryCount, errorMessage);

        if (retryCount < sagaInstance.getMaxRetries()) {
            Instant deadline = Instant.now().plusMillis(stepTimeoutMs);
            SagaStatus awaitingState = awaitingStateForStep(sagaInstance.getCurrentStep());
            int rows = sagaInstanceRepository.markRetry(
                    sagaInstance.getId(), sagaInstance.getCurrentStep(), awaitingState, deadline,
                    retryCount + 1, errorMessage, SagaStatus.notRetryableStatuses());
            if (rows == 0) {
                log.warn("Retry transition missed (terminal/compensating) - skipped - correlationId={}", correlationId);
                sagaMetrics.responseRaceSkipped();
                return;
            }
            sagaInstance.setState(awaitingState);
            sagaInstance.setDeadlineAt(deadline);
            sagaInstance.setRetryCount(retryCount + 1);
            sagaInstance.setErrorMessage(errorMessage);

            log.info("Retrying saga - correlationId={}, retryCount={}/{}, step={}",
                    correlationId, retryCount + 1, sagaInstance.getMaxRetries(), sagaInstance.getCurrentStep());

            retryCurrentStep(sagaInstance);
        } else {
            log.error("Max retries exceeded - correlationId={}, starting compensation, error={}",
                    correlationId, errorMessage);
            sagaInstance.setErrorMessage(errorMessage);
            startCompensation(sagaInstance);
        }
    }

    private void retryCurrentStep(SagaInstance sagaInstance) {
        try {
            String correlationId = sagaInstance.getCorrelationId();
            UserCreatedEvent event = objectMapper.readValue(sagaInstance.getSagaPayload(), UserCreatedEvent.class);

            switch (sagaInstance.getCurrentStep()) {
                case SEND_NOTIFICATION:
                    sendNotificationRequest(sagaInstance, event);
                    break;
                case CREATE_CABINET:
                    sendCabinetRequest(sagaInstance);
                    break;
                case CALCULATE_NUTRITION:
                    sendNutritionRequest(sagaInstance);
                    break;
                default:
                    log.warn("Unknown step for retry - correlationId={}, step={}",
                            correlationId, sagaInstance.getCurrentStep());
            }
        } catch (Exception e) {
            log.error("Error during retry - correlationId={}", sagaInstance.getCorrelationId(), e);
            startCompensation(sagaInstance);
        }
    }

    /**
     * Точка входа timeout-компенсации (вызывается SagaInstanceTimeoutMonitor ПОСЛЕ атомарного
     * захвата экземпляра). Захват уже перевёл сагу в COMPENSATING — здесь выполняется сама
     * компенсация. Повторный вызов для уже компенсированной/завершённой саги безопасен.
     */
    @Transactional
    public void compensateTimedOutSaga(UUID sagaId, String reason) {
        SagaInstance sagaInstance = sagaInstanceRepository.findById(sagaId).orElse(null);
        if (sagaInstance == null) {
            log.warn("Timeout compensation: saga not found - sagaId={}", sagaId);
            return;
        }
        if (sagaInstance.getState() != SagaStatus.COMPENSATING) {
            log.warn("Timeout compensation skipped: saga {} not COMPENSATING (state={})",
                    sagaId, sagaInstance.getState());
            return;
        }
        runCompensation(sagaInstance, reason);
    }

    private void startCompensation(SagaInstance sagaInstance) {
        String correlationId = sagaInstance.getCorrelationId();
        String reason = sagaInstance.getErrorMessage();

        int rows = sagaInstanceRepository.markCompensating(
                sagaInstance.getId(), reason, SagaStatus.COMPENSATING, SagaStatus.notRetryableStatuses());
        if (rows == 0) {
            log.warn("Compensation not started: saga terminal or already compensating - correlationId={}, state={}",
                    correlationId, sagaInstance.getState());
            sagaMetrics.timeoutSkipped();
            return;
        }

        sagaInstance.setState(SagaStatus.COMPENSATING);
        sagaInstance.setDeadlineAt(null);

        log.info("Starting compensation - correlationId={}, failedStep={}, error={}",
                correlationId, sagaInstance.getCurrentStep(), reason);
        runCompensation(sagaInstance, reason);
    }

    private void runCompensation(SagaInstance sagaInstance, String reason) {
        String correlationId = sagaInstance.getCorrelationId();
        SagaStep failedStep = sagaInstance.getCurrentStep();
        sagaMetrics.compensationStarted();

        try {
            // Компенсируем в обратном порядке относительно пройденных шагов.
            // Используем fall-through для выполнения всех необходимых компенсаций.
            switch (failedStep) {
                case CALCULATE_NUTRITION:
                    sendCabinetCompensation(sagaInstance);
                    // fallthrough
                case CREATE_CABINET:
                    sendNotificationCompensation(sagaInstance);
                    // fallthrough
                case SEND_NOTIFICATION:
                case CREATE_USER:
                    sendUserCompensation(sagaInstance);
                    break;
                default:
                    log.warn("Unknown step for compensation - correlationId={}, step={}", correlationId, failedStep);
            }
            sagaMetrics.compensationCompleted();
        } catch (Exception e) {
            log.error("Error during compensation - correlationId={}", correlationId, e);
            sagaMetrics.compensationFailed();
            sagaInstanceRepository.markCompensationFailed(
                    sagaInstance.getId(), "Compensation failed: " + e.getMessage(),
                    SagaStatus.FAILED, SagaStatus.COMPENSATING);
        }
    }

    private void sendCabinetCompensation(SagaInstance sagaInstance) {
        CompensationEvent event = CompensationEvent.builder()
                .correlationId(sagaInstance.getCorrelationId())
                .userId(sagaInstance.getUserId())
                .action("DELETE_CABINET")
                .reason(sagaInstance.getErrorMessage())
                .build();
        saveToOutbox(sagaInstance, topics.getCabinetCompensate(), event);
        log.info("Sent cabinet compensation - correlationId={}", sagaInstance.getCorrelationId());
    }

    private void sendNotificationCompensation(SagaInstance sagaInstance) {
        CompensationEvent event = CompensationEvent.builder()
                .correlationId(sagaInstance.getCorrelationId())
                .userId(sagaInstance.getUserId())
                .action("CANCEL_NOTIFICATION")
                .reason(sagaInstance.getErrorMessage())
                .build();
        saveToOutbox(sagaInstance, topics.getNotificationCompensate(), event);
        log.info("Sent notification compensation - correlationId={}", sagaInstance.getCorrelationId());
    }

    private void sendUserCompensation(SagaInstance sagaInstance) {
        String correlationId = sagaInstance.getCorrelationId();
        CompensationEvent event = CompensationEvent.builder()
                .correlationId(correlationId)
                .userId(sagaInstance.getUserId())
                .action("DELETE_USER")
                .reason(sagaInstance.getErrorMessage())
                .build();

        saveToOutbox(sagaInstance, topics.getUserCompensate(), event);

        int rows = sagaInstanceRepository.markCompensated(
                sagaInstance.getId(), SagaStatus.COMPENSATED, SagaStatus.COMPENSATING, Instant.now());
        sagaInstance.setState(SagaStatus.COMPENSATED);
        sagaInstance.setDeadlineAt(null);

        if (rows == 1) {
            log.info("Compensation completed (User deleted) - correlationId={}, state=COMPENSATED", correlationId);
        } else {
            log.warn("Saga was not COMPENSATING when finalizing compensation - correlationId={}", correlationId);
        }
    }

    private static SagaStatus awaitingStateForStep(SagaStep step) {
        return switch (step) {
            case SEND_NOTIFICATION -> SagaStatus.USER_CREATED;
            case CREATE_CABINET -> SagaStatus.NOTIFICATION_SENT;
            case CALCULATE_NUTRITION -> SagaStatus.CABINET_CREATED;
            default -> SagaStatus.STARTED;
        };
    }
}
