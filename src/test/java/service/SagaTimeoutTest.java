package service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.example.config.SagaTopicsProperties;
import org.example.model.CabinetResponseEvent;
import org.example.model.CompensationEvent;
import org.example.model.NotificationResponseEvent;
import org.example.model.NutritionResponseEvent;
import org.example.model.SagaInstance;
import org.example.model.SagaStatus;
import org.example.model.SagaStep;
import org.example.repository.SagaInstanceRepository;
import org.example.repository.SagaStateRepository;
import org.example.service.SagaOrchestrator;
import org.example.service.SagaTimeoutMonitor;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.stubbing.Answer;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@SuppressWarnings("unchecked")
class SagaTimeoutTest {

    private static final String CABINET_TOPIC = "cabinet.compensate";
    private static final String NOTIFICATION_TOPIC = "notification.compensate";
    private static final String USER_TOPIC = "user.compensate";

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final Map<UUID, SagaInstance> db = new ConcurrentHashMap<>();
    private final List<String> sentActions = new CopyOnWriteArrayList<>();
    private final List<String> sentTopics = new CopyOnWriteArrayList<>();

    private SagaInstanceRepository repository;
    private KafkaTemplate<String, String> kafkaTemplate;
    private SagaOrchestrator orchestrator;
    private SagaTimeoutMonitor monitor;

    @BeforeEach
    void setUp() {
        repository = mock(SagaInstanceRepository.class);
        kafkaTemplate = mock(KafkaTemplate.class);
        SagaTopicsProperties topics = mock(SagaTopicsProperties.class);
        when(topics.getCabinetCompensate()).thenReturn(CABINET_TOPIC);
        when(topics.getNotificationCompensate()).thenReturn(NOTIFICATION_TOPIC);
        when(topics.getUserCompensate()).thenReturn(USER_TOPIC);
        when(topics.getCabinetCreate()).thenReturn("cabinet.create");

        PlatformTransactionManager txManager = mock(PlatformTransactionManager.class);
        when(txManager.getTransaction(any())).thenAnswer(i -> new SimpleTransactionStatus());

        when(repository.findById(any())).thenAnswer(i -> load(i.getArgument(0)));
        when(repository.findByCorrelationId(anyString())).thenAnswer(i -> db.values().stream()
                .filter(s -> s.getCorrelationId().equals(i.getArgument(0))).findFirst().map(this::copy));
        Answer<SagaInstance> save = i -> store(i.getArgument(0));
        when(repository.save(any(SagaInstance.class))).thenAnswer(save);
        when(repository.saveAndFlush(any(SagaInstance.class))).thenAnswer(save);
        when(repository.findDueSagaIds(any(), any(), any())).thenAnswer(i -> db.values().stream()
                .filter(s -> s.getDeadlineAt() != null && !s.getDeadlineAt().isAfter(i.getArgument(0)))
                .filter(s -> !SagaOrchestrator.TERMINAL_STATES.contains(s.getState()))
                .map(SagaInstance::getId).toList());

        when(kafkaTemplate.send(anyString(), anyString(), anyString())).thenAnswer(i -> {
            record(i.getArgument(0), i.getArgument(2));
            return CompletableFuture.completedFuture(null);
        });

        orchestrator = new SagaOrchestrator(repository, mock(SagaStateRepository.class), kafkaTemplate,
                objectMapper, List.of(), topics, txManager);
        monitor = new SagaTimeoutMonitor(mock(SagaStateRepository.class), repository, orchestrator);
    }

    @Test
    void timeoutFiresAfterDeadlineAndCompensatesInReverseOrder() {
        SagaInstance saga = persist(SagaStatus.NOTIFICATION_SENT, SagaStep.CREATE_CABINET, Instant.now().minusSeconds(1));

        assertTrue(orchestrator.handleTimeout(saga.getId()));

        SagaInstance result = db.get(saga.getId());
        assertEquals(SagaStatus.COMPENSATED, result.getState());
        assertNull(result.getDeadlineAt());
        assertEquals("", result.getCompensationPending());
        assertTrue(result.getErrorMessage().contains("Timeout"));
        assertEquals(List.of("DELETE_CABINET", "CANCEL_NOTIFICATION"), sentActions);
        assertEquals(List.of(CABINET_TOPIC, NOTIFICATION_TOPIC), sentTopics);
    }

    @Test
    void timeoutDoesNotFireBeforeDeadlineOrWithoutDeadline() {
        SagaInstance pending = persist(SagaStatus.USER_CREATED, SagaStep.SEND_NOTIFICATION, Instant.now().plusSeconds(60));
        SagaInstance noDeadline = persist(SagaStatus.USER_CREATED, SagaStep.SEND_NOTIFICATION, null);

        assertFalse(orchestrator.handleTimeout(pending.getId()));
        assertFalse(orchestrator.handleTimeout(noDeadline.getId()));
        monitor.checkDueSagaInstances();

        assertEquals(SagaStatus.USER_CREATED, db.get(pending.getId()).getState());
        assertEquals(SagaStatus.USER_CREATED, db.get(noDeadline.getId()).getState());
        assertTrue(sentActions.isEmpty());
    }

    @Test
    void completedSagaIsIgnored() {
        SagaInstance saga = persist(SagaStatus.COMPLETED, SagaStep.CALCULATE_NUTRITION, Instant.now().minusSeconds(60));

        assertFalse(orchestrator.handleTimeout(saga.getId()));
        orchestrator.resumeCompensation(saga.getId());
        monitor.checkDueSagaInstances();

        assertEquals(SagaStatus.COMPLETED, db.get(saga.getId()).getState());
        assertTrue(sentActions.isEmpty());
    }

    @Test
    void repeatedTimeoutDoesNotCompensateAgain() {
        SagaInstance saga = persist(SagaStatus.USER_CREATED, SagaStep.SEND_NOTIFICATION, Instant.now().minusSeconds(1));

        monitor.checkDueSagaInstances();
        monitor.checkDueSagaInstances();
        assertFalse(orchestrator.handleTimeout(saga.getId()));
        orchestrator.resumeCompensation(saga.getId());

        assertEquals(List.of("CANCEL_NOTIFICATION"), sentActions);
        assertEquals(SagaStatus.COMPENSATED, db.get(saga.getId()).getState());
    }

    @Test
    void stepFailureCompensatesCompletedStepsInReverseOrder() {
        SagaInstance saga = persist(SagaStatus.CABINET_CREATED, SagaStep.CALCULATE_NUTRITION, Instant.now().plusSeconds(60));
        saga.setRetryCount(saga.getMaxRetries());
        store(saga);

        orchestrator.handleNutritionResponse(NutritionResponseEvent.builder()
                .correlationId(saga.getCorrelationId()).userId(saga.getUserId()).success(false).errorMessage("boom").build());

        assertEquals(List.of("DELETE_CABINET", "CANCEL_NOTIFICATION"), sentActions);
        assertEquals(SagaStatus.COMPENSATED, db.get(saga.getId()).getState());
    }

    @Test
    void compensationErrorKeepsSagaCompensatingAndRetriesOnlyRemainingActions() {
        SagaInstance saga = persist(SagaStatus.NOTIFICATION_SENT, SagaStep.CREATE_CABINET, Instant.now().minusSeconds(1));
        failTopic(NOTIFICATION_TOPIC, 1);

        assertTrue(orchestrator.handleTimeout(saga.getId()));

        SagaInstance afterFailure = db.get(saga.getId());
        assertEquals(SagaStatus.COMPENSATING, afterFailure.getState());
        assertEquals("CANCEL_NOTIFICATION", afterFailure.getCompensationPending());
        assertEquals(1, afterFailure.getCompensationAttempts());
        assertTrue(afterFailure.getDeadlineAt().isAfter(Instant.now()));
        assertEquals(List.of("DELETE_CABINET"), sentActions);

        monitor.checkDueSagaInstances();
        assertEquals(List.of("DELETE_CABINET"), sentActions, "retry must wait for the retry delay");

        afterFailure.setDeadlineAt(Instant.now().minusSeconds(1));
        store(afterFailure);
        monitor.checkDueSagaInstances();

        assertEquals(List.of("DELETE_CABINET", "CANCEL_NOTIFICATION"), sentActions);
        assertEquals(SagaStatus.COMPENSATED, db.get(saga.getId()).getState());
    }

    @Test
    void exhaustedCompensationEndsInFailedNotCompensated() {
        ReflectionTestUtils.setField(orchestrator, "maxCompensationAttempts", 2);
        ReflectionTestUtils.setField(orchestrator, "compensationRetryDelayMs", 0L);
        SagaInstance saga = persist(SagaStatus.USER_CREATED, SagaStep.SEND_NOTIFICATION, Instant.now().minusSeconds(1));
        failTopic(NOTIFICATION_TOPIC, Integer.MAX_VALUE);

        monitor.checkDueSagaInstances();
        monitor.checkDueSagaInstances();
        monitor.checkDueSagaInstances();

        SagaInstance result = db.get(saga.getId());
        assertEquals(SagaStatus.FAILED, result.getState());
        assertEquals(2, result.getCompensationAttempts());
        assertEquals("CANCEL_NOTIFICATION", result.getCompensationPending());
        assertNull(result.getDeadlineAt());
        assertTrue(sentActions.isEmpty());
    }

    @Test
    void activeLeaseBlocksSecondCompensator() {
        SagaInstance saga = persist(SagaStatus.COMPENSATING, SagaStep.CREATE_CABINET, Instant.now().plusSeconds(60));
        saga.setCompensationPending("DELETE_CABINET,CANCEL_NOTIFICATION");
        store(saga);

        orchestrator.resumeCompensation(saga.getId());
        monitor.checkDueSagaInstances();

        assertTrue(sentActions.isEmpty());
        assertEquals(SagaStatus.COMPENSATING, db.get(saga.getId()).getState());
    }

    @Test
    void concurrentTimeoutProcessingCompensatesOnce() throws Exception {
        SagaInstance saga = persist(SagaStatus.NOTIFICATION_SENT, SagaStep.CREATE_CABINET, Instant.now().minusSeconds(1));
        CyclicBarrier bothLoaded = new CyclicBarrier(2);
        AtomicInteger firstReads = new AtomicInteger(2);
        doAnswer(i -> {
            Optional<SagaInstance> loaded = load(i.getArgument(0));
            if (firstReads.getAndDecrement() > 0) {
                bothLoaded.await(5, TimeUnit.SECONDS);
            }
            return loaded;
        }).when(repository).findById(any());

        Thread first = new Thread(monitor::checkDueSagaInstances);
        Thread second = new Thread(monitor::checkDueSagaInstances);
        first.start();
        second.start();
        first.join(10_000);
        second.join(10_000);
        monitor.checkDueSagaInstances();

        assertEquals(List.of("DELETE_CABINET", "CANCEL_NOTIFICATION"), sentActions);
        assertEquals(SagaStatus.COMPENSATED, db.get(saga.getId()).getState());
    }

    @Test
    void lateResponseAfterTimeoutDoesNotAdvanceSaga() {
        SagaInstance saga = persist(SagaStatus.USER_CREATED, SagaStep.SEND_NOTIFICATION, Instant.now().minusSeconds(1));
        assertTrue(orchestrator.handleTimeout(saga.getId()));
        sentTopics.clear();

        orchestrator.handleNotificationResponse(NotificationResponseEvent.builder()
                .correlationId(saga.getCorrelationId()).userId(saga.getUserId()).success(true).build());

        assertEquals(SagaStatus.COMPENSATED, db.get(saga.getId()).getState());
        assertEquals(SagaStep.SEND_NOTIFICATION, db.get(saga.getId()).getCurrentStep());
        assertTrue(sentTopics.isEmpty());
    }

    @Test
    void forwardCommandIsNotPublishedWhenResponseTransactionDoesNotCommit() {
        SagaInstance saga = persist(SagaStatus.USER_CREATED, SagaStep.SEND_NOTIFICATION, Instant.now().plusSeconds(60));
        NotificationResponseEvent success = new NotificationResponseEvent();
        success.setCorrelationId(saga.getCorrelationId());
        success.setSuccess(true);

        TransactionSynchronizationManager.initSynchronization();
        try {
            orchestrator.handleNotificationResponse(success);
            assertFalse(sentTopics.contains("cabinet.create"));
            TransactionSynchronizationManager.getSynchronizations().forEach(TransactionSynchronization::afterCommit);
            assertTrue(sentTopics.contains("cabinet.create"));
        } finally {
            TransactionSynchronizationManager.clearSynchronization();
        }
    }

    @Test
    void synchronousForwardSendFailureIsRetried() {
        SagaInstance saga = persist(SagaStatus.USER_CREATED, SagaStep.SEND_NOTIFICATION, Instant.now().plusSeconds(60));
        AtomicInteger failures = new AtomicInteger(1);
        doAnswer(i -> {
            if (i.getArgument(0).equals("cabinet.create") && failures.getAndDecrement() > 0) {
                throw new IllegalStateException("metadata timeout");
            }
            record(i.getArgument(0), i.getArgument(2));
            return CompletableFuture.completedFuture(null);
        }).when(kafkaTemplate).send(anyString(), anyString(), anyString());
        NotificationResponseEvent success = new NotificationResponseEvent();
        success.setCorrelationId(saga.getCorrelationId());
        success.setSuccess(true);

        orchestrator.handleNotificationResponse(success);

        SagaInstance result = db.get(saga.getId());
        assertEquals(1, result.getRetryCount());
        assertEquals(SagaStep.CREATE_CABINET, result.getCurrentStep());
        assertEquals(List.of("cabinet.create"), sentTopics);
    }

    @Test
    void timeoutAfterNotificationSentDoesNotDeleteExistingAccount() {
        SagaInstance saga = persist(SagaStatus.NOTIFICATION_SENT, SagaStep.CREATE_CABINET, Instant.now().minusSeconds(1));

        monitor.checkDueSagaInstances();
        monitor.checkDueSagaInstances();

        assertEquals(SagaStatus.COMPENSATED, db.get(saga.getId()).getState());
        assertEquals(List.of("DELETE_CABINET", "CANCEL_NOTIFICATION"), sentActions);
        assertFalse(sentTopics.contains(USER_TOPIC));
    }

    @Test
    void cabinetFailureDoesNotDeleteUser() {
        SagaInstance saga = persist(SagaStatus.NOTIFICATION_SENT, SagaStep.CREATE_CABINET, Instant.now().plusSeconds(60));
        saga.setRetryCount(saga.getMaxRetries());
        store(saga);

        orchestrator.handleCabinetResponse(CabinetResponseEvent.builder()
                .correlationId(saga.getCorrelationId()).userId(saga.getUserId()).success(false).errorMessage("boom").build());

        assertEquals(SagaStatus.COMPENSATED, db.get(saga.getId()).getState());
        assertEquals(List.of("CANCEL_NOTIFICATION"), sentActions);
        assertFalse(sentTopics.contains(USER_TOPIC));
    }

    @Test
    void sagaThatCreatedUserDeletesItLastAndOnlyOnce() {
        SagaInstance saga = persist(SagaStatus.NOTIFICATION_SENT, SagaStep.CREATE_CABINET, Instant.now().minusSeconds(1));
        saga.setUserCreatedBySaga(true);
        store(saga);

        monitor.checkDueSagaInstances();
        monitor.checkDueSagaInstances();
        assertFalse(orchestrator.handleTimeout(saga.getId()));

        assertEquals(SagaStatus.COMPENSATED, db.get(saga.getId()).getState());
        assertEquals(List.of("DELETE_CABINET", "CANCEL_NOTIFICATION", "DELETE_USER"), sentActions);
        assertEquals(List.of(CABINET_TOPIC, NOTIFICATION_TOPIC, USER_TOPIC), sentTopics);
    }

    private SagaInstance persist(SagaStatus state, SagaStep step, Instant deadline) {
        SagaInstance saga = SagaInstance.builder()
                .id(UUID.randomUUID())
                .correlationId(UUID.randomUUID().toString())
                .userId(UUID.randomUUID().toString())
                .userEmail("user@example.com")
                .sagaPayload("{\"correlationId\":\"c\",\"userId\":\"u\"}")
                .state(state)
                .currentStep(step)
                .deadlineAt(deadline)
                .build();
        return store(saga);
    }

    private Optional<SagaInstance> load(UUID id) {
        return Optional.ofNullable(db.get(id)).map(this::copy);
    }

    private synchronized SagaInstance store(SagaInstance saga) {
        SagaInstance current = db.get(saga.getId());
        if (current != null && !Objects.equals(current.getVersion(), saga.getVersion())) {
            throw new ObjectOptimisticLockingFailureException(SagaInstance.class, saga.getId());
        }
        saga.setVersion(saga.getVersion() == null ? 0 : saga.getVersion() + 1);
        db.put(saga.getId(), copy(saga));
        return saga;
    }

    private SagaInstance copy(SagaInstance saga) {
        return saga.toBuilder().build();
    }

    private void record(String topic, String payload) throws Exception {
        sentTopics.add(topic);
        if (topic.endsWith(".compensate")) {
            sentActions.add(objectMapper.readValue(payload, CompensationEvent.class).getAction());
        }
    }

    private void failTopic(String failingTopic, int failures) {
        AtomicInteger remaining = new AtomicInteger(failures);
        doAnswer(i -> {
            String topic = i.getArgument(0);
            if (topic.equals(failingTopic) && remaining.getAndDecrement() > 0) {
                return CompletableFuture.failedFuture(new IllegalStateException("broker unavailable"));
            }
            record(topic, i.getArgument(2));
            return CompletableFuture.completedFuture(null);
        }).when(kafkaTemplate).send(anyString(), anyString(), anyString());
    }
}
