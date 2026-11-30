package integration;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.example.SagaOrchestratorApplication;
import org.example.config.SagaTopicsProperties;
import org.example.model.CompensationEvent;
import org.example.model.NotificationResponseEvent;
import org.example.model.SagaInstance;
import org.example.model.SagaStatus;
import org.example.model.SagaStep;
import org.example.model.UserCreatedEvent;
import org.example.repository.SagaInstanceRepository;
import org.example.service.SagaOrchestrator;
import org.example.service.SagaTimeoutMonitor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.ActiveProfiles;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(classes = SagaOrchestratorApplication.class, properties = {
        "saga.timeout-ms=60000",
        "saga.timeout-check-initial-delay-ms=3600000",
        "saga.timeout-check-interval-ms=3600000"
})
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 1, topics = {
        "saga.notification.send", "saga.cabinet.create",
        "saga.notification.compensate", "saga.cabinet.compensate", "saga.user.compensate"
})
class SagaTimeoutIT {

    private static final List<String> COMMAND_TOPICS = List.of(
            "saga.notification.send", "saga.cabinet.create",
            "saga.notification.compensate", "saga.cabinet.compensate", "saga.user.compensate");

    @Autowired
    private SagaOrchestrator orchestrator;
    @Autowired
    private SagaTimeoutMonitor monitor;
    @Autowired
    private SagaInstanceRepository repository;
    @Autowired
    private SagaTopicsProperties topics;
    @Autowired
    private EmbeddedKafkaBroker broker;
    @Autowired
    private ObjectMapper objectMapper;

    private Consumer<String, String> consumer;
    private final List<ConsumerRecord<String, String>> received = new ArrayList<>();

    @BeforeEach
    void setUp() {
        Map<String, Object> props = KafkaTestUtils.consumerProps("saga-timeout-it-" + UUID.randomUUID(), "false", broker);
        props.put("auto.offset.reset", "latest");
        consumer = new DefaultKafkaConsumerFactory<>(props, new StringDeserializer(), new StringDeserializer())
                .createConsumer();
        broker.consumeFromEmbeddedTopics(consumer, false, COMMAND_TOPICS.toArray(String[]::new));
    }

    @AfterEach
    void tearDown() {
        consumer.close();
    }

    @Test
    void deadlineIsPersistedWhenStepCommandIsSent() {
        String correlationId = UUID.randomUUID().toString();
        Instant before = Instant.now();

        orchestrator.startSaga(userCreated(correlationId));

        SagaInstance saga = repository.findByCorrelationId(correlationId).orElseThrow();
        assertThat(saga.getDeadlineAt()).isAfterOrEqualTo(before.plusSeconds(59)).isBefore(Instant.now().plusSeconds(61));
        assertThat(saga.getVersion()).isNotNull();
        assertThat(recordsFor(correlationId, 1)).extracting(ConsumerRecord::topic)
                .containsExactly(topics.getNotificationSend());
    }

    @Test
    void timeoutOfSagaPersistedBeforeRestartIsDetectedAndCompensated() throws Exception {
        SagaInstance saga = persist(SagaStatus.NOTIFICATION_SENT, SagaStep.CREATE_CABINET,
                Instant.now().minusSeconds(5), null);

        monitor.checkDueSagaInstances();

        SagaInstance result = repository.findById(saga.getId()).orElseThrow();
        assertThat(result.getState()).isEqualTo(SagaStatus.COMPENSATED);
        assertThat(result.getDeadlineAt()).isNull();
        assertThat(actions(recordsFor(saga.getCorrelationId(), 3)))
                .containsExactlyInAnyOrder(
                        topics.getCabinetCompensate() + ":DELETE_CABINET",
                        topics.getNotificationCompensate() + ":CANCEL_NOTIFICATION",
                        topics.getUserCompensate() + ":DELETE_USER");
    }

    @Test
    void interruptedCompensationResumesWithRemainingActionsOnly() throws Exception {
        SagaInstance saga = persist(SagaStatus.COMPENSATING, SagaStep.CREATE_CABINET,
                Instant.now().minusSeconds(5), "DELETE_USER");

        monitor.checkDueSagaInstances();

        assertThat(repository.findById(saga.getId()).orElseThrow().getState()).isEqualTo(SagaStatus.COMPENSATED);
        assertThat(actions(recordsFor(saga.getCorrelationId(), 1)))
                .containsExactly(topics.getUserCompensate() + ":DELETE_USER");
    }

    @Test
    void concurrentAndRepeatedTimeoutChecksCompensateOnce() throws Exception {
        SagaInstance saga = persist(SagaStatus.USER_CREATED, SagaStep.SEND_NOTIFICATION,
                Instant.now().minusSeconds(5), null);

        ExecutorService executor = Executors.newFixedThreadPool(4);
        CountDownLatch start = new CountDownLatch(1);
        for (int i = 0; i < 4; i++) {
            executor.submit(() -> {
                start.await();
                monitor.checkDueSagaInstances();
                return null;
            });
        }
        start.countDown();
        executor.shutdown();
        assertThat(executor.awaitTermination(30, TimeUnit.SECONDS)).isTrue();
        monitor.checkDueSagaInstances();

        assertThat(repository.findById(saga.getId()).orElseThrow().getState()).isEqualTo(SagaStatus.COMPENSATED);
        assertThat(actions(recordsFor(saga.getCorrelationId(), 2)))
                .containsExactlyInAnyOrder(
                        topics.getNotificationCompensate() + ":CANCEL_NOTIFICATION",
                        topics.getUserCompensate() + ":DELETE_USER");
    }

    @Test
    void redeliveredEventsAfterTimeoutAreIgnored() {
        String correlationId = UUID.randomUUID().toString();
        orchestrator.startSaga(userCreated(correlationId));
        orchestrator.startSaga(userCreated(correlationId));
        SagaInstance saga = repository.findByCorrelationId(correlationId).orElseThrow();
        saga.setDeadlineAt(Instant.now().minusSeconds(1));
        repository.save(saga);

        monitor.checkDueSagaInstances();
        NotificationResponseEvent lateSuccess = NotificationResponseEvent.builder()
                .correlationId(correlationId).userId(saga.getUserId()).success(true).build();
        orchestrator.handleNotificationResponse(lateSuccess);
        orchestrator.handleNotificationResponse(lateSuccess);

        SagaInstance result = repository.findByCorrelationId(correlationId).orElseThrow();
        assertThat(result.getState()).isEqualTo(SagaStatus.COMPENSATED);
        assertThat(result.getCurrentStep()).isEqualTo(SagaStep.SEND_NOTIFICATION);
        assertThat(repository.findAll()).filteredOn(s -> s.getCorrelationId().equals(correlationId)).hasSize(1);
        assertThat(recordsFor(correlationId, 3)).extracting(ConsumerRecord::topic)
                .containsExactlyInAnyOrder(topics.getNotificationSend(),
                        topics.getNotificationCompensate(), topics.getUserCompensate());
    }

    private SagaInstance persist(SagaStatus state, SagaStep step, Instant deadline, String pending) {
        return repository.saveAndFlush(SagaInstance.builder()
                .id(UUID.randomUUID())
                .correlationId(UUID.randomUUID().toString())
                .userId(UUID.randomUUID().toString())
                .userEmail("it@example.com")
                .sagaPayload("{}")
                .state(state)
                .currentStep(step)
                .deadlineAt(deadline)
                .compensationPending(pending)
                .build());
    }

    private UserCreatedEvent userCreated(String correlationId) {
        return UserCreatedEvent.builder()
                .correlationId(correlationId)
                .userId(UUID.randomUUID().toString())
                .email("it@example.com")
                .username("it-user")
                .success(true)
                .build();
    }

    /** Polls until {@code expected} records arrive for the key, then keeps polling briefly to catch duplicates. */
    private List<ConsumerRecord<String, String>> recordsFor(String key, int expected) {
        long deadline = System.currentTimeMillis() + 15_000;
        long settleUntil = Long.MAX_VALUE;
        while (System.currentTimeMillis() < Math.min(deadline, settleUntil)) {
            consumer.poll(Duration.ofMillis(200)).forEach(received::add);
            if (settleUntil == Long.MAX_VALUE && byKey(key).size() >= expected) {
                settleUntil = System.currentTimeMillis() + 1_500;
            }
        }
        return byKey(key);
    }

    private List<ConsumerRecord<String, String>> byKey(String key) {
        return received.stream().filter(r -> key.equals(r.key())).toList();
    }

    private List<String> actions(List<ConsumerRecord<String, String>> records) throws Exception {
        List<String> result = new ArrayList<>();
        for (ConsumerRecord<String, String> record : records) {
            result.add(record.topic() + ":" + objectMapper.readValue(record.value(), CompensationEvent.class).getAction());
        }
        return result;
    }
}
