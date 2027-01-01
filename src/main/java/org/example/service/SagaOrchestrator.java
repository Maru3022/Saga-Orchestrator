package org.example.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.example.config.SagaTopicsProperties;
import org.example.model.*;
import org.example.repository.SagaInstanceRepository;
import org.example.repository.SagaStateRepository;
import org.example.service.handlers.StepHandler;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

@Slf4j
@Service
public class SagaOrchestrator {

    public static final String SAGA_TYPE = "CREATE_PROGRAM";

    public static final String ACTION_CANCEL_NOTIFICATION = "CANCEL_NOTIFICATION";
    public static final String ACTION_DELETE_CABINET = "DELETE_CABINET";
    public static final String ACTION_DELETE_USER = "DELETE_USER";

    public static final Set<SagaStatus> TERMINAL_STATES =
            EnumSet.of(SagaStatus.COMPLETED, SagaStatus.COMPENSATED, SagaStatus.FAILED);
    private static final Set<SagaStatus> INACTIVE_STATES =
            EnumSet.of(SagaStatus.COMPLETED, SagaStatus.COMPENSATING, SagaStatus.COMPENSATED, SagaStatus.FAILED);

    private static final List<SagaStep> FORWARD_STEPS =
            List.of(SagaStep.CREATE_USER, SagaStep.SEND_NOTIFICATION, SagaStep.CREATE_CABINET,
                    SagaStep.CALCULATE_NUTRITION);
    private static final Map<SagaStep, String> COMPENSATION_ACTIONS = Map.of(
            SagaStep.CREATE_USER, ACTION_DELETE_USER,
            SagaStep.SEND_NOTIFICATION, ACTION_CANCEL_NOTIFICATION,
            SagaStep.CREATE_CABINET, ACTION_DELETE_CABINET);

    private final SagaInstanceRepository sagaInstanceRepository;
    private final SagaStateRepository sagaStateRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final List<StepHandler> stepHandlers;
    private final SagaTopicsProperties topics;
    private final PlatformTransactionManager transactionManager;

    public SagaOrchestrator(
            SagaInstanceRepository sagaInstanceRepository,
            SagaStateRepository sagaStateRepository,
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            @Qualifier("sagaStepHandlers") List<StepHandler> stepHandlers,
            SagaTopicsProperties topics,
            PlatformTransactionManager transactionManager) {
        this.sagaInstanceRepository = sagaInstanceRepository;
        this.sagaStateRepository = sagaStateRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.stepHandlers = stepHandlers;
        this.topics = topics;
        this.transactionManager = transactionManager;
    }

    @Value("${saga.timeout-ms:120000}")
    private long stepTimeoutMs = 120000;

    @Value("${saga.compensation.lease-ms:60000}")
    private long compensationLeaseMs = 60000;

    @Value("${saga.compensation.retry-delay-ms:30000}")
    private long compensationRetryDelayMs = 30000;

    @Value("${saga.compensation.max-attempts:5}")
    private int maxCompensationAttempts = 5;

    @Value("${saga.kafka.send-timeout-ms:10000}")
    private long kafkaSendTimeoutMs = 10000;

    @Transactional
    public void startSaga(UserCreatedEvent event) {
        String correlationId = event.getCorrelationId();
        
        log.info("Starting saga - correlationId={}, userId={}",
                correlationId, event.getUserId());

        // Idempotency check
        if (sagaInstanceRepository.existsByCorrelationId(correlationId)) {
            log.warn("Saga already exists for correlationId={}, ignoring duplicate", correlationId);
            return;
        }

        // Create SagaInstance
        SagaInstance sagaInstance = SagaInstance.builder()
                .id(UUID.randomUUID())
                .correlationId(correlationId)
                .userId(event.getUserId())
                .userEmail(event.getEmail())
                .state(SagaStatus.STARTED)
                .currentStep(SagaStep.SEND_NOTIFICATION)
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
        
        log.info("Saga instance created - correlationId={}, sagaId={}, state={}",
                correlationId, sagaInstance.getId(), sagaInstance.getState());

        // Send to notification service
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

        if (SagaState.STATUS_COMPENSATING.equals(state.getStatus())) {
            handleCompensationEvent(state, sagaEvent);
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
                        Map<String, Object> nextPayload = new HashMap<>();
                        if (state.getPayload() != null) {
                            nextPayload.putAll(state.getPayload());
                        }
                        if (sagaEvent.getData() != null) {
                            nextPayload.putAll(sagaEvent.getData());
                        }
                        state.setPayload(nextPayload);
                        state.setCurrentStep(handler.getStepName());
                        sagaStateRepository.save(state);

                        handler.processForward(new SagaEvent(
                                state.getSagaId(), handler.getStepName(), "START", nextPayload));
                    }, () -> {
                        state.setStatus(SagaState.STATUS_COMPLETED);
                        sagaStateRepository.save(state);
                    });
        } else if ("FAILED".equals(sagaEvent.getStatus())) {
            compensateState(state.getSagaId(), "Step failed: " + sagaEvent.getStepName(),
                    current -> SagaState.STATUS_IN_PROGRESS.equals(current.getStatus()), sagaEvent);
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

    private void handleCompensationEvent(SagaState observed, SagaEvent event) {
        String lockToken = sagaStateRepository.tryLock(observed.getSagaId()).orElse(null);
        if (lockToken == null) {
            log.info("Compensation acknowledgement is already being processed - sagaId={}", observed.getSagaId());
            return;
        }
        try {
            SagaState state = sagaStateRepository.findById(observed.getSagaId()).orElse(null);
            boolean rollbackDone = "ROLLBACK".equals(event.getStatus());
            boolean nonCompensatable = "FAILED".equals(event.getStatus())
                    && "NON_COMPENSATABLE".equals(event.getErrorCode());
            if (state == null || !SagaState.STATUS_COMPENSATING.equals(state.getStatus())
                    || (!rollbackDone && !"FAILED".equals(event.getStatus()))
                    || !Objects.equals(state.getCurrentStep(), event.getStepName())) {
                log.warn("Ignoring stale or unexpected compensation event - sagaId={}, expectedStep={}, actualStep={}, status={}",
                        observed.getSagaId(), state == null ? null : state.getCurrentStep(),
                        event.getStepName(), event.getStatus());
                return;
            }

            List<String> pending = new ArrayList<>(state.getCompensationPending());
            if (pending.isEmpty() || !Objects.equals(pending.get(0), event.getStepName())) {
                log.warn("Ignoring compensation acknowledgement not matching pending action - sagaId={}, step={}",
                        state.getSagaId(), event.getStepName());
                return;
            }
            if ("FAILED".equals(event.getStatus()) && !nonCompensatable) {
                String error = "Compensation failed at step " + event.getStepName()
                        + (event.getErrorCode() == null ? "" : " (" + event.getErrorCode() + ")");
                state.setLastCompensationError(error);
                if (state.getCompensationAttempts() >= maxCompensationAttempts) {
                    state.setStatus(SagaState.STATUS_FAILED);
                    state.setFailureReason((state.getFailureReason() == null ? "" : state.getFailureReason() + "; ")
                            + error + "; compensation attempts exhausted");
                    sagaStateRepository.save(state);
                    log.error("Saga compensation attempts exhausted - sagaId={}, step={}, attempts={}",
                            state.getSagaId(), event.getStepName(), state.getCompensationAttempts());
                } else {
                    sagaStateRepository.save(state);
                    log.warn("Saga compensation failed and will be retried - sagaId={}, step={}, attempt={}/{}",
                            state.getSagaId(), event.getStepName(), state.getCompensationAttempts(), maxCompensationAttempts);
                }
                return;
            }
            pending.remove(0);
            state.setCompensationAttempts(0);
            state.setLastCompensationError(null);
            if (nonCompensatable) {
                String warning = "Non-compensatable side effect at step " + event.getStepName();
                state.setFailureReason(state.getFailureReason() == null
                        ? warning : state.getFailureReason() + "; " + warning);
                log.warn("Saga compensation cannot reverse external side effect - sagaId={}, step={}",
                        state.getSagaId(), event.getStepName());
            }
            state.setCompensationPending(pending);
            if (pending.isEmpty()) {
                state.setStatus(SagaState.STATUS_FAILED);
                state.setFailureReason(state.getFailureReason() == null
                        ? "Saga compensated after failure" : state.getFailureReason());
                sagaStateRepository.save(state);
                return;
            }
            state.setCurrentStep(pending.get(0));
            state.setCompensationAttempts(0);
            state.setLastCompensationError(null);
            sagaStateRepository.save(state);
            dispatchCompensation(state);
        } finally {
            sagaStateRepository.unlock(observed.getSagaId(), lockToken);
        }
    }

    private void dispatchCompensation(SagaState state) {
        List<String> pending = state.getCompensationPending();
        if (pending == null || pending.isEmpty()) {
            state.setStatus(SagaState.STATUS_FAILED);
            sagaStateRepository.save(state);
            return;
        }
        while (!pending.isEmpty()) {
            String step = pending.get(0);
            StepHandler handler = stepHandlers.stream()
                    .filter(candidate -> candidate.getStepName().equals(step))
                    .findFirst()
                    .orElseThrow(() -> new IllegalStateException("No compensation handler for step " + step));
            state.setCurrentStep(step);
            if (handler.requiresRollbackAcknowledgement()) {
                if (state.getCompensationAttempts() >= maxCompensationAttempts) {
                    state.setStatus(SagaState.STATUS_FAILED);
                    state.setFailureReason((state.getFailureReason() == null ? "" : state.getFailureReason() + "; ")
                            + "Compensation attempts exhausted at step " + step);
                    sagaStateRepository.save(state);
                    log.error("Saga compensation attempts exhausted before dispatch - sagaId={}, step={}, attempts={}",
                            state.getSagaId(), step, state.getCompensationAttempts());
                    return;
                }
                state.setCompensationAttempts(state.getCompensationAttempts() + 1);
                sagaStateRepository.save(state);
                handler.processRollback(new SagaEvent(
                        state.getSagaId(), step, "ROLLBACK", state.getPayload()));
                return;
            }
            log.info("Skipping acknowledgement for local no-op compensation - sagaId={}, step={}",
                    state.getSagaId(), step);
            pending.remove(0);
            state.setCompensationPending(pending);
        }
        state.setStatus(SagaState.STATUS_FAILED);
        state.setFailureReason(state.getFailureReason() == null
                ? "Saga compensated after failure" : state.getFailureReason());
        sagaStateRepository.save(state);
    }

    /**
     * Rolls back a timed-out (IN_PROGRESS) or interrupted (COMPENSATING) Redis saga, provided it has not changed
     * since the monitor observed it.
     */
    public void failAndRollback(SagaState observed, String reason) {
        if (observed == null) {
            return;
        }
        compensateState(observed.getSagaId(), reason, current ->
                current.getUpdatedAt() == observed.getUpdatedAt()
                        && (SagaState.STATUS_IN_PROGRESS.equals(current.getStatus())
                        || SagaState.STATUS_COMPENSATING.equals(current.getStatus())), null);
    }

    /**
     * Re-dispatches the first unacknowledged compensation for a saga left COMPENSATING.
     * The command must be idempotent at the service boundary because a crash can occur
     * after Kafka accepts a command but before its acknowledgement is persisted.
     */
    public void resumeCompensation(SagaState observed) {
        if (observed == null || !SagaState.STATUS_COMPENSATING.equals(observed.getStatus())) {
            return;
        }
        compensateState(observed.getSagaId(), observed.getFailureReason(), current ->
                current.getUpdatedAt() == observed.getUpdatedAt()
                        && SagaState.STATUS_COMPENSATING.equals(current.getStatus()), null);
    }

    private void compensateState(String sagaId, String reason, Predicate<SagaState> eligible, SagaEvent failedEvent) {
        String lockToken = sagaStateRepository.tryLock(sagaId).orElse(null);
        if (lockToken == null) {
            log.warn("Saga state {} is already being compensated", sagaId);
            return;
        }
        try {
            SagaState state = sagaStateRepository.findById(sagaId).orElse(null);
            if (state == null || !eligible.test(state)) {
                return;
            }
            String failedStep = failedEvent != null ? failedEvent.getStepName() : state.getCurrentStep();
            log.warn("Compensating saga state {} at step {}: {}", sagaId, failedStep, reason);

            if (SagaState.STATUS_IN_PROGRESS.equals(state.getStatus())
                    || (SagaState.STATUS_COMPENSATING.equals(state.getStatus())
                    && (state.getCompensationPending() == null || state.getCompensationPending().isEmpty()))) {
                int failedIndex = -1;
                for (int i = 0; i < stepHandlers.size(); i++) {
                    if (stepHandlers.get(i).getStepName().equals(failedStep)) {
                        failedIndex = i;
                        break;
                    }
                }
                if (failedIndex < 0) {
                    throw new IllegalStateException("No handler found for failed step " + failedStep);
                }
                List<String> pending = new ArrayList<>();
                for (int i = failedIndex; i >= 0; i--) {
                    pending.add(stepHandlers.get(i).getStepName());
                }
                state.setCompensationPending(pending);
                if (failedEvent != null && failedEvent.getData() != null && !failedEvent.getData().isEmpty()) {
                    Map<String, Object> merged = new HashMap<>();
                    if (state.getPayload() != null) {
                        merged.putAll(state.getPayload());
                    }
                    merged.putAll(failedEvent.getData());
                    state.setPayload(merged);
                }
            }
            state.setStatus(SagaState.STATUS_COMPENSATING);
            state.setFailureReason(reason);
            if (state.getCompensationPending() == null || state.getCompensationPending().isEmpty()) {
                state.setStatus(SagaState.STATUS_FAILED);
                sagaStateRepository.save(state);
                return;
            }
            state.setCurrentStep(state.getCompensationPending().get(0));
            sagaStateRepository.save(state);
            dispatchCompensation(state);
        } finally {
            sagaStateRepository.unlock(sagaId, lockToken);
        }
    }

    private void sendNotificationRequest(SagaInstance sagaInstance, UserCreatedEvent event) {
        try {
            String correlationId = sagaInstance.getCorrelationId();
            String topic = topics.getNotificationSend();
            
            String message = objectMapper.writeValueAsString(event);
            
            armDeadline(sagaInstance);
            sendStepCommand(sagaInstance.getId(), topic, correlationId, message);
            
            log.info("Sent notification request - correlationId={}, topic={}, step={}",
                    correlationId, topic, SagaStep.SEND_NOTIFICATION);

            sagaInstance.setState(SagaStatus.USER_CREATED);
            sagaInstanceRepository.save(sagaInstance);
        } catch (Exception e) {
            log.error("Failed to send notification request - correlationId={}",
                    sagaInstance.getCorrelationId(), e);
            handleFailure(sagaInstance, "Failed to send notification: " + e.getMessage());
        }
    }

    @Transactional
    public void handleNotificationResponse(NotificationResponseEvent event) {
        String correlationId = event.getCorrelationId();
        
        log.info("Handling notification response - correlationId={}, success={}, userId={}",
                correlationId, event.isSuccess(), event.getUserId());

        SagaInstance sagaInstance = sagaInstanceRepository.findByCorrelationId(correlationId)
                .orElse(null);

        if (sagaInstance == null) {
            log.error("Saga instance not found - correlationId={}", correlationId);
            return;
        }

        if (!isActive(sagaInstance)) {
            log.warn("Late notification response ignored for inactive saga - correlationId={}, state={}",
                    correlationId, sagaInstance.getState());
            return;
        }

        if (sagaInstance.getCurrentStep() != SagaStep.SEND_NOTIFICATION) {
            log.warn("Duplicate or out-of-order notification response ignored - correlationId={}, currentStep={}, expectedStep={}",
                    correlationId, sagaInstance.getCurrentStep(), SagaStep.SEND_NOTIFICATION);
            return;
        }

        if (event.isSuccess()) {
            sagaInstance.setState(SagaStatus.NOTIFICATION_SENT);
            sagaInstance.setCurrentStep(SagaStep.CREATE_CABINET);
            sagaInstanceRepository.save(sagaInstance);
            
            log.info("Notification sent successfully - correlationId={}, moving to next step",
                    correlationId);
            
            sendCabinetRequest(sagaInstance);
        } else {
            log.warn("Notification failed - correlationId={}, error={}", 
                    correlationId, event.getErrorMessage());
            sagaInstance.setState(SagaStatus.NOTIFICATION_FAILED);
            sagaInstanceRepository.save(sagaInstance);
            handleFailure(sagaInstance, event.getErrorMessage());
        }
    }

    private void sendCabinetRequest(SagaInstance sagaInstance) {
        try {
            String correlationId = sagaInstance.getCorrelationId();
            String topic = topics.getCabinetCreate();
            
            UserCreatedEvent event = objectMapper.readValue(sagaInstance.getSagaPayload(), 
                    UserCreatedEvent.class);
            
            String message = objectMapper.writeValueAsString(event);
            armDeadline(sagaInstance);
            sagaInstanceRepository.save(sagaInstance);
            sendStepCommand(sagaInstance.getId(), topic, correlationId, message);
            
            log.info("Sent cabinet create request - correlationId={}, topic={}, step={}",
                    correlationId, topic, SagaStep.CREATE_CABINET);
        } catch (Exception e) {
            log.error("Failed to send cabinet request - correlationId={}",
                    sagaInstance.getCorrelationId(), e);
            handleFailure(sagaInstance, "Failed to send cabinet request: " + e.getMessage());
        }
    }

    @Transactional
    public void handleCabinetResponse(CabinetResponseEvent event) {
        String correlationId = event.getCorrelationId();
        
        log.info("Handling cabinet response - correlationId={}, success={}, userId={}",
                correlationId, event.isSuccess(), event.getUserId());

        SagaInstance sagaInstance = sagaInstanceRepository.findByCorrelationId(correlationId)
                .orElse(null);

        if (sagaInstance == null) {
            log.error("Saga instance not found - correlationId={}", correlationId);
            return;
        }

        if (!isActive(sagaInstance)) {
            log.warn("Late cabinet response ignored for inactive saga - correlationId={}, state={}",
                    correlationId, sagaInstance.getState());
            return;
        }

        if (sagaInstance.getCurrentStep() != SagaStep.CREATE_CABINET) {
            log.warn("Duplicate or out-of-order cabinet response ignored - correlationId={}, currentStep={}, expectedStep={}",
                    correlationId, sagaInstance.getCurrentStep(), SagaStep.CREATE_CABINET);
            return;
        }

        if (event.isSuccess()) {
            sagaInstance.setState(SagaStatus.CABINET_CREATED);
            sagaInstance.setCurrentStep(SagaStep.CALCULATE_NUTRITION);
            sagaInstanceRepository.save(sagaInstance);
            
            log.info("Cabinet created successfully - correlationId={}, cabinetId={}, moving to next step",
                    correlationId, event.getCabinetId());
            
            sendNutritionRequest(sagaInstance);
        } else {
            log.warn("Cabinet creation failed - correlationId={}, error={}",
                    correlationId, event.getErrorMessage());
            sagaInstance.setState(SagaStatus.CABINET_FAILED);
            sagaInstanceRepository.save(sagaInstance);
            handleFailure(sagaInstance, event.getErrorMessage());
        }
    }

    private void sendNutritionRequest(SagaInstance sagaInstance) {
        try {
            String correlationId = sagaInstance.getCorrelationId();
            String topic = topics.getNutritionCalculate();
            
            UserCreatedEvent event = objectMapper.readValue(sagaInstance.getSagaPayload(),
                    UserCreatedEvent.class);
            
            String message = objectMapper.writeValueAsString(event);
            armDeadline(sagaInstance);
            sagaInstanceRepository.save(sagaInstance);
            sendStepCommand(sagaInstance.getId(), topic, correlationId, message);
            
            log.info("Sent nutrition calculate request - correlationId={}, topic={}, step={}",
                    correlationId, topic, SagaStep.CALCULATE_NUTRITION);
        } catch (Exception e) {
            log.error("Failed to send nutrition request - correlationId={}",
                    sagaInstance.getCorrelationId(), e);
            handleFailure(sagaInstance, "Failed to send nutrition request: " + e.getMessage());
        }
    }

    @Transactional
    public void handleNutritionResponse(NutritionResponseEvent event) {
        String correlationId = event.getCorrelationId();
        
        log.info("Handling nutrition response - correlationId={}, success={}, userId={}",
                correlationId, event.isSuccess(), event.getUserId());

        SagaInstance sagaInstance = sagaInstanceRepository.findByCorrelationId(correlationId)
                .orElse(null);

        if (sagaInstance == null) {
            log.error("Saga instance not found - correlationId={}", correlationId);
            return;
        }

        if (!isActive(sagaInstance)) {
            log.warn("Late nutrition response ignored for inactive saga - correlationId={}, state={}",
                    correlationId, sagaInstance.getState());
            return;
        }

        if (sagaInstance.getCurrentStep() != SagaStep.CALCULATE_NUTRITION) {
            log.warn("Duplicate or out-of-order nutrition response ignored - correlationId={}, currentStep={}, expectedStep={}",
                    correlationId, sagaInstance.getCurrentStep(), SagaStep.CALCULATE_NUTRITION);
            return;
        }

        if (event.isSuccess()) {
            sagaInstance.setState(SagaStatus.COMPLETED);
            sagaInstance.setCompletedAt(Instant.now());
            sagaInstance.setDeadlineAt(null);
            sagaInstanceRepository.save(sagaInstance);
            
            log.info("Saga completed successfully - correlationId={}, completedAt={}",
                    correlationId, sagaInstance.getCompletedAt());
        } else {
            log.warn("Nutrition calculation failed - correlationId={}, error={}",
                    correlationId, event.getErrorMessage());
            sagaInstance.setState(SagaStatus.NUTRITION_FAILED);
            sagaInstanceRepository.save(sagaInstance);
            handleFailure(sagaInstance, event.getErrorMessage());
        }
    }

    @Transactional
    public void handleFailure(SagaInstance sagaInstance, String errorMessage) {
        String correlationId = sagaInstance.getCorrelationId();
        
        log.warn("Handling saga failure - correlationId={}, currentStep={}, retryCount={}, error={}",
                correlationId, sagaInstance.getCurrentStep(), sagaInstance.getRetryCount(), errorMessage);

        if (sagaInstance.getRetryCount() < sagaInstance.getMaxRetries()) {
            sagaInstance.setRetryCount(sagaInstance.getRetryCount() + 1);
            sagaInstance.setErrorMessage(errorMessage);
            sagaInstanceRepository.save(sagaInstance);
            
            log.info("Retrying saga - correlationId={}, retryCount={}/{}, step={}",
                    correlationId, sagaInstance.getRetryCount(), sagaInstance.getMaxRetries(),
                    sagaInstance.getCurrentStep());
            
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
            UserCreatedEvent event = objectMapper.readValue(sagaInstance.getSagaPayload(),
                    UserCreatedEvent.class);
            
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
            log.error("Error during retry - correlationId={}",
                    sagaInstance.getCorrelationId(), e);
            startCompensation(sagaInstance);
        }
    }

    @Transactional
    public void startCompensation(SagaInstance sagaInstance) {
        beginCompensation(sagaInstance, false);
    }

    /**
     * Fails an active saga whose step deadline has passed and schedules compensation.
     * Returns false when the saga is not (or no longer) eligible for timeout handling.
     */
    @Transactional
    public boolean handleTimeout(UUID sagaId) {
        SagaInstance sagaInstance = sagaInstanceRepository.findById(sagaId).orElse(null);
        if (sagaInstance == null || !isActive(sagaInstance) || !isDue(sagaInstance, Instant.now())) {
            return false;
        }

        log.warn("Saga timed out - correlationId={}, step={}, deadlineAt={}",
                sagaInstance.getCorrelationId(), sagaInstance.getCurrentStep(), sagaInstance.getDeadlineAt());

        sagaInstance.setErrorMessage("Timeout waiting for step " + sagaInstance.getCurrentStep());
        beginCompensation(sagaInstance, true);
        return true;
    }

    /**
     * Sends pending compensation commands of a COMPENSATING saga in reverse step order.
     * Ownership is claimed through an optimistic-locked lease on deadlineAt; progress is persisted after
     * every acknowledged send, so a restart or another instance resumes from the first unsent action.
     */
    public void resumeCompensation(UUID sagaId) {
        SagaInstance sagaInstance = claimCompensation(sagaId);
        if (sagaInstance == null) {
            return;
        }

        Deque<String> pending = new ArrayDeque<>(parseActions(sagaInstance.getCompensationPending()));
        while (!pending.isEmpty()) {
            String action = pending.peekFirst();
            try {
                sendCompensation(sagaInstance, action);
            } catch (Exception e) {
                log.error("Compensation action failed - correlationId={}, action={}",
                        sagaInstance.getCorrelationId(), action, e);
                recordCompensationFailure(sagaId, sagaInstance.getVersion(), action, e);
                return;
            }
            pending.removeFirst();
            sagaInstance = persistCompensationProgress(sagaId, sagaInstance.getVersion(), List.copyOf(pending));
            if (sagaInstance == null) {
                return;
            }
        }
        if (sagaInstance.getState() == SagaStatus.COMPENSATING) {
            persistCompensationProgress(sagaId, sagaInstance.getVersion(), List.of());
        }
    }

    private void beginCompensation(SagaInstance sagaInstance, boolean includeCurrentStep) {
        String correlationId = sagaInstance.getCorrelationId();
        if (!isActive(sagaInstance)) {
            log.warn("Compensation already started or saga finished - correlationId={}, state={}",
                    correlationId, sagaInstance.getState());
            return;
        }

        List<String> plan = compensationPlan(sagaInstance, includeCurrentStep);
        log.info("Starting compensation - correlationId={}, failedStep={}, plan={}, error={}",
                correlationId, sagaInstance.getCurrentStep(), plan, sagaInstance.getErrorMessage());

        sagaInstance.setState(SagaStatus.COMPENSATING);
        sagaInstance.setCompensationPending(String.join(",", plan));
        sagaInstance.setCompensationAttempts(0);
        sagaInstance.setDeadlineAt(Instant.now());
        sagaInstanceRepository.save(sagaInstance);

        UUID sagaId = sagaInstance.getId();
        runAfterCommit(() -> resumeCompensation(sagaId));
    }

    private SagaInstance claimCompensation(UUID sagaId) {
        return requiresNew().execute(status -> {
            SagaInstance saga = sagaInstanceRepository.findById(sagaId).orElse(null);
            Instant now = Instant.now();
            if (saga == null || saga.getState() != SagaStatus.COMPENSATING || !isDue(saga, now)) {
                return null;
            }
            if (saga.getCompensationPending() == null) {
                saga.setCompensationPending(String.join(",", compensationPlan(saga, false)));
            }
            saga.setDeadlineAt(now.plusMillis(compensationLeaseMs));
            return sagaInstanceRepository.saveAndFlush(saga);
        });
    }

    private SagaInstance persistCompensationProgress(UUID sagaId, Long expectedVersion, List<String> remaining) {
        return requiresNew().execute(status -> {
            SagaInstance saga = loadOwned(sagaId, expectedVersion);
            if (saga == null) {
                return null;
            }
            saga.setCompensationPending(String.join(",", remaining));
            if (remaining.isEmpty()) {
                saga.setState(SagaStatus.COMPENSATED);
                saga.setDeadlineAt(null);
                saga.setCompletedAt(Instant.now());
                log.info("Compensation completed - correlationId={}, state=COMPENSATED", saga.getCorrelationId());
            } else {
                saga.setDeadlineAt(Instant.now().plusMillis(compensationLeaseMs));
            }
            return sagaInstanceRepository.saveAndFlush(saga);
        });
    }

    private void recordCompensationFailure(UUID sagaId, Long expectedVersion, String action, Exception error) {
        requiresNew().executeWithoutResult(status -> {
            SagaInstance saga = loadOwned(sagaId, expectedVersion);
            if (saga == null) {
                return;
            }
            int attempts = saga.getCompensationAttempts() + 1;
            saga.setCompensationAttempts(attempts);
            saga.setErrorMessage("Compensation failed at " + action + ": " + error.getMessage());
            if (attempts >= maxCompensationAttempts) {
                saga.setState(SagaStatus.FAILED);
                saga.setDeadlineAt(null);
                log.error("Compensation attempts exhausted - correlationId={}, action={}, attempts={}, state=FAILED",
                        saga.getCorrelationId(), action, attempts);
            } else {
                saga.setDeadlineAt(Instant.now().plusMillis(compensationRetryDelayMs));
                log.warn("Compensation will be retried - correlationId={}, action={}, attempt={}/{}",
                        saga.getCorrelationId(), action, attempts, maxCompensationAttempts);
            }
            sagaInstanceRepository.saveAndFlush(saga);
        });
    }

    private SagaInstance loadOwned(UUID sagaId, Long expectedVersion) {
        SagaInstance saga = sagaInstanceRepository.findById(sagaId).orElse(null);
        if (saga == null || saga.getState() != SagaStatus.COMPENSATING
                || !Objects.equals(saga.getVersion(), expectedVersion)) {
            log.warn("Compensation ownership lost - sagaId={}", sagaId);
            return null;
        }
        return saga;
    }

    /** Reverse-order compensations for the steps this saga actually executed. */
    private static List<String> compensationPlan(SagaInstance saga, boolean includeFailedStep) {
        List<String> plan = new ArrayList<>();
        int failedIndex = FORWARD_STEPS.indexOf(saga.getCurrentStep());
        for (int i = includeFailedStep ? failedIndex : failedIndex - 1; i >= 0; i--) {
            SagaStep step = FORWARD_STEPS.get(i);
            if (step == SagaStep.CREATE_USER && !Boolean.TRUE.equals(saga.getUserCreatedBySaga())) {
                continue;
            }
            String action = COMPENSATION_ACTIONS.get(step);
            if (action != null) {
                plan.add(action);
            }
        }
        return plan;
    }

    private void sendCompensation(SagaInstance sagaInstance, String action) throws Exception {
        String correlationId = sagaInstance.getCorrelationId();
        CompensationEvent event = CompensationEvent.builder()
                .correlationId(correlationId)
                .userId(sagaInstance.getUserId())
                .action(action)
                .reason(sagaInstance.getErrorMessage())
                .build();

        String message = objectMapper.writeValueAsString(event);
        kafkaTemplate.send(compensationTopic(action), correlationId, message)
                .get(kafkaSendTimeoutMs, TimeUnit.MILLISECONDS);

        log.info("Sent compensation - correlationId={}, action={}", correlationId, action);
    }

    private String compensationTopic(String action) {
        return switch (action) {
            case ACTION_DELETE_CABINET -> topics.getCabinetCompensate();
            case ACTION_CANCEL_NOTIFICATION -> topics.getNotificationCompensate();
            case ACTION_DELETE_USER -> topics.getUserCompensate();
            default -> throw new IllegalArgumentException("Unknown compensation action: " + action);
        };
    }

    private static List<String> parseActions(String actions) {
        if (actions == null || actions.isBlank()) {
            return List.of();
        }
        return Arrays.asList(actions.split(","));
    }

    private static boolean isActive(SagaInstance sagaInstance) {
        return !INACTIVE_STATES.contains(sagaInstance.getState());
    }

    private static boolean isDue(SagaInstance sagaInstance, Instant now) {
        return sagaInstance.getDeadlineAt() != null && !sagaInstance.getDeadlineAt().isAfter(now);
    }

    private void armDeadline(SagaInstance sagaInstance) {
        sagaInstance.setDeadlineAt(Instant.now().plusMillis(stepTimeoutMs));
    }

    private TransactionTemplate requiresNew() {
        TransactionTemplate template = new TransactionTemplate(transactionManager);
        template.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        return template;
    }

    /**
     * Publishes a forward step command after the surrounding transaction commits, so a rolled-back step
     * transition never emits a command. Synchronous send errors go through the regular retry path.
     */
    private void sendStepCommand(UUID sagaId, String topic, String correlationId, String message) {
        runAfterCommit(() -> {
            try {
                kafkaTemplate.send(topic, correlationId, message)
                        .get(kafkaSendTimeoutMs, TimeUnit.MILLISECONDS);
            } catch (Exception e) {
                log.error("Failed to send step command - correlationId={}, topic={}", correlationId, topic, e);
                requiresNew().executeWithoutResult(status -> sagaInstanceRepository.findById(sagaId)
                        .filter(SagaOrchestrator::isActive)
                        .ifPresent(current -> handleFailure(current,
                                "Failed to send to " + topic + ": " + e.getMessage())));
            }
        });
    }

    private static void runAfterCommit(Runnable action) {
        Runnable safeAction = () -> {
            try {
                action.run();
            } catch (Exception e) {
                log.error("Deferred Kafka send failed, timeout monitor will handle the saga", e);
            }
        };
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    safeAction.run();
                }
            });
        } else {
            safeAction.run();
        }
    }
}
