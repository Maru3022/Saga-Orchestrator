package org.example.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.example.model.SagaEvent;
import org.example.model.SagaState;
import org.example.repository.SagaStateRepository;
import org.example.service.handlers.StepHandler;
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
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(classes = org.example.SagaOrchestratorApplication.class, properties = {
        "saga.compensation.retry-delay-ms=0",
        "saga.timeout-check-interval-ms=3600000",
        "saga.timeout-check-initial-delay-ms=3600000"
})
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 1, topics = {
        "saga-notification-command",
        "saga-trains-command",
        "saga-nutrition-command"
})
@Testcontainers
class SagaRedisCompensationRetryIT {

    private static final String NOTIFICATION_COMMAND_TOPIC = "saga-notification-command";
    private static final String TRAINS_COMMAND_TOPIC = "saga-trains-command";

    @Container
    static final GenericContainer<?> redis =
            new GenericContainer<>(DockerImageName.parse("redis:7-alpine")).withExposedPorts(6379);

    @DynamicPropertySource
    static void redisProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", redis::getFirstMappedPort);
    }

    @Autowired
    private SagaOrchestrator orchestrator;

    @Autowired
    private SagaTimeoutMonitor timeoutMonitor;

    @Autowired
    private SagaStateRepository stateRepository;

    @Autowired
    private EmbeddedKafkaBroker broker;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private List<StepHandler> stepHandlers;

    private Consumer<String, String> notificationConsumer;
    private Consumer<String, String> trainsConsumer;
    private String sagaId;

    @BeforeEach
    void setUp() {
        notificationConsumer = createConsumer("redis-saga-notification-" + UUID.randomUUID(),
                NOTIFICATION_COMMAND_TOPIC);
        trainsConsumer = createConsumer("redis-saga-trains-" + UUID.randomUUID(), TRAINS_COMMAND_TOPIC);
    }

    @AfterEach
    void tearDown() {
        if (notificationConsumer != null) notificationConsumer.close();
        if (trainsConsumer != null) trainsConsumer.close();
        if (sagaId != null) stateRepository.delete(sagaId);
    }

    @Test
    void failedCompensationIsRetriedAndRemainingStepsAreCompensatedInReverseOrder() throws Exception {
        SagaState started = orchestrator.startSaga("CREATE_PROGRAM",
                Map.of("userId", "retry-user", "email", "retry@example.test"));
        sagaId = started.getSagaId();

        assertEquals(List.of("NOTIFICATION", "TRAINS", "NUTRITION"),
                stepHandlers.stream().map(StepHandler::getStepName).toList());
        SagaState persistedStart = stateRepository.findById(sagaId).orElseThrow();
        assertEquals(SagaState.STATUS_IN_PROGRESS, persistedStart.getStatus());
        assertEquals("NOTIFICATION", persistedStart.getCurrentStep());
        assertCommand(notificationConsumer, NOTIFICATION_COMMAND_TOPIC, "NOTIFICATION", "EXECUTE");

        orchestrator.handleEvent(new SagaEvent(sagaId, "NOTIFICATION", "SUCCESS",
                Map.of("notificationAccepted", true)));
        SagaState afterNotification = stateRepository.findById(sagaId).orElseThrow();
        assertEquals(SagaState.STATUS_IN_PROGRESS, afterNotification.getStatus());
        assertEquals("TRAINS", afterNotification.getCurrentStep());
        assertCommand(trainsConsumer, TRAINS_COMMAND_TOPIC, "TRAINS", "EXECUTE");

        orchestrator.handleEvent(new SagaEvent(sagaId, "TRAINS", "FAILED",
                Map.of("failure", "injected downstream failure")));
        assertCommand(trainsConsumer, TRAINS_COMMAND_TOPIC, "TRAINS", "ROLLBACK");

        SagaState afterDispatch = stateRepository.findById(sagaId).orElseThrow();
        assertEquals(SagaState.STATUS_COMPENSATING, afterDispatch.getStatus());
        assertEquals(1, afterDispatch.getCompensationAttempts());
        assertEquals(java.util.List.of("TRAINS", "NOTIFICATION"), afterDispatch.getCompensationPending());

        SagaEvent failedAcknowledgement = new SagaEvent(sagaId, "TRAINS", "FAILED", Map.of());
        failedAcknowledgement.setErrorCode("REMOTE_SERVICE_UNAVAILABLE");
        orchestrator.handleEvent(failedAcknowledgement);

        SagaState afterFailure = stateRepository.findById(sagaId).orElseThrow();
        assertEquals(SagaState.STATUS_COMPENSATING, afterFailure.getStatus());
        assertEquals(1, afterFailure.getCompensationAttempts());
        assertTrue(afterFailure.getLastCompensationError().contains("REMOTE_SERVICE_UNAVAILABLE"));
        assertEquals(java.util.List.of("TRAINS", "NOTIFICATION"), afterFailure.getCompensationPending());

        timeoutMonitor.checkStuckSagaStates();

        assertCommand(trainsConsumer, TRAINS_COMMAND_TOPIC, "TRAINS", "ROLLBACK");
        SagaState afterRetry = stateRepository.findById(sagaId).orElseThrow();
        assertEquals(2, afterRetry.getCompensationAttempts());
        assertEquals(SagaState.STATUS_COMPENSATING, afterRetry.getStatus());

        orchestrator.handleEvent(new SagaEvent(sagaId, "TRAINS", "ROLLBACK", Map.of()));
        assertCommand(notificationConsumer, NOTIFICATION_COMMAND_TOPIC, "NOTIFICATION", "ROLLBACK");

        orchestrator.handleEvent(new SagaEvent(sagaId, "NOTIFICATION", "ROLLBACK", Map.of()));
        SagaState completed = stateRepository.findById(sagaId).orElseThrow();
        assertEquals(SagaState.STATUS_FAILED, completed.getStatus());
        assertTrue(completed.getCompensationPending().isEmpty());
        assertEquals(0, completed.getCompensationAttempts());
    }

    private Consumer<String, String> createConsumer(String groupId, String topic) {
        Map<String, Object> properties = KafkaTestUtils.consumerProps(groupId, "false", broker);
        properties.put("auto.offset.reset", "latest");
        Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(
                properties, new StringDeserializer(), new StringDeserializer()).createConsumer();
        broker.consumeFromEmbeddedTopics(consumer, false, topic);
        return consumer;
    }

    private void assertCommand(Consumer<String, String> consumer, String topic,
                               String expectedStep, String expectedStatus) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (System.nanoTime() < deadline) {
            for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(250))) {
                if (!topic.equals(record.topic())) continue;
                JsonNode command = objectMapper.readTree(record.value());
                if (expectedStep.equals(command.path("step").asText())
                        && expectedStatus.equals(command.path("status").asText())) {
                    return;
                }
            }
        }
        fail("Did not receive " + expectedStatus + " command for " + expectedStep + " on " + topic);
    }
}
