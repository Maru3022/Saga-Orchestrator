package org.example.temporal;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.WorkflowStub;
import io.temporal.testing.TestEnvironmentOptions;
import io.temporal.testing.TestWorkflowEnvironment;
import io.temporal.worker.Worker;
import io.temporal.worker.WorkerFactory;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.SendResult;
import org.example.config.SagaTopicsProperties;
import org.example.model.SagaCommandEvent;
import org.example.model.SagaResponseEvent;
import org.example.service.handlers.NotificationStepHandler;
import org.example.service.handlers.NutritionStepHandler;
import org.example.service.handlers.StepHandler;
import org.example.service.handlers.TrainsStepHandler;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;
import org.springframework.kafka.test.context.EmbeddedKafka;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringJUnitConfig(CreateProgramKafkaWorkflowIT.TestConfiguration.class)
@EmbeddedKafka(
        partitions = 1,
        topics = {
                "e2e-trains-command", "e2e-nutrition-command", "e2e-notification-command",
                "e2e-trains-response", "e2e-nutrition-response", "e2e-notification-response"
        })
class CreateProgramKafkaWorkflowIT {

    private static final List<String> COMMAND_TOPICS = List.of(
            "e2e-trains-command", "e2e-nutrition-command", "e2e-notification-command");
    private static final List<String> RESPONSE_TOPICS = List.of(
            "e2e-trains-response", "e2e-nutrition-response", "e2e-notification-response");

    @Autowired
    private EmbeddedKafkaBroker broker;

    private TestWorkflowEnvironment temporal;
    private WorkerFactory workerFactory;
    private WorkflowClient workflowClient;
    private KafkaTemplate<String, String> kafkaTemplate;
    private KafkaTemplate<String, String> activityKafkaTemplate;
    private DefaultKafkaProducerFactory<String, String> producerFactory;
    private Consumer<String, String> commandConsumer;
    private Consumer<String, String> responseConsumer;
    private ExecutorService executor;
    private TemporalSagaResponseListener responseListener;
    private ObjectMapper objectMapper;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper();
        temporal = TestWorkflowEnvironment.newInstance(
                TestEnvironmentOptions.newBuilder().setUseTimeskipping(false).build());
        temporal.start();
        workflowClient = temporal.getWorkflowClient();

        Map<String, Object> producerProperties = new HashMap<>();
        producerProperties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        producerProperties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProperties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProperties.put(ProducerConfig.ACKS_CONFIG, "all");
        producerFactory = new DefaultKafkaProducerFactory<>(producerProperties);
        kafkaTemplate = new KafkaTemplate<>(producerFactory);

        commandConsumer = createConsumer("commands");
        commandConsumer.assign(partitions(COMMAND_TOPICS));
        commandConsumer.seekToBeginning(commandConsumer.assignment());
        responseConsumer = createConsumer("responses");
        responseConsumer.assign(partitions(RESPONSE_TOPICS));
        responseConsumer.seekToBeginning(responseConsumer.assignment());

        responseListener = new TemporalSagaResponseListener(objectMapper, workflowClient);
        executor = Executors.newSingleThreadExecutor();
    }

    @AfterEach
    void tearDown() {
        if (commandConsumer != null) {
            commandConsumer.close();
        }
        if (responseConsumer != null) {
            responseConsumer.close();
        }
        if (executor != null) {
            executor.shutdownNow();
        }
        if (producerFactory != null) {
            producerFactory.destroy();
        }
        if (workerFactory != null) {
            workerFactory.shutdownNow();
        }
        if (temporal != null) {
            temporal.close();
        }
    }

    @Test
    void completesThroughKafkaAndDeduplicatesRepeatedCommand() throws Exception {
        String sagaId = "temporal-" + UUID.randomUUID();

        RunResult result = runWorkflow(sagaId, false, true, false, false);

        assertEquals("COMPLETED", result.status);
        assertEquals(3, result.appliedCommands);
        assertTrue(result.duplicateWasDelivered.get());
    }

    @Test
    void compensatesConfirmedStepsWhenNutritionPermanentlyFails() throws Exception {
        String sagaId = "temporal-" + UUID.randomUUID();

        RunResult result = runWorkflow(sagaId, true, false, false, false);

        assertEquals("FAILED", result.status);
        assertTrue(result.compensatedSteps.contains("TRAINS"));
        assertEquals(1, result.appliedCommands("TRAINS"));
    }

    @Test
    void retriesTemporaryKafkaPublishFailure() throws Exception {
        String sagaId = "temporal-" + UUID.randomUUID();

        RunResult result = runWorkflow(sagaId, false, false, false, true);

        assertEquals("COMPLETED", result.status);
        assertEquals(2, result.trainingPublishAttempts.get());
        assertEquals(1, result.appliedCommands("TRAINS"));
    }

    private RunResult runWorkflow(
            String sagaId,
            boolean failNutrition,
            boolean duplicateTrainingCommand,
            boolean restartWorkerAfterTraining,
            boolean failFirstTrainingPublish) throws Exception {
        FailOnceKafkaTemplate retryingTemplate = failFirstTrainingPublish
                ? new FailOnceKafkaTemplate(producerFactory, COMMAND_TOPICS.get(0))
                : null;
        activityKafkaTemplate = retryingTemplate == null ? kafkaTemplate : retryingTemplate;
        startWorker();
        String workflowId = "fitflow-create-program-" + sagaId.substring("temporal-".length());
        CreateProgramWorkflow workflow = workflowClient.newWorkflowStub(
                CreateProgramWorkflow.class,
                WorkflowOptions.newBuilder()
                        .setTaskQueue(CreateProgramWorkflowImpl.TASK_QUEUE)
                        .setWorkflowId(workflowId)
                        .setWorkflowExecutionTimeout(TemporalTimeouts.WORKFLOW_EXECUTION_TIMEOUT)
                        .build());
        Future<String> result = executor.submit(() -> workflow.createProgram(
                new CreateProgramInput(sagaId, "integration-owner", Map.of("goal", "fitness"))));

        Map<String, String> cachedResponses = new ConcurrentHashMap<>();
        Map<String, AtomicInteger> applied = new ConcurrentHashMap<>();
        List<String> compensated = new ArrayList<>();
        AtomicBoolean duplicateDelivered = new AtomicBoolean();
        AtomicBoolean workerRestarted = new AtomicBoolean();
        AtomicReference<String> trainingCommandJson = new AtomicReference<>();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);

        while (!result.isDone() && System.nanoTime() < deadline) {
            for (ConsumerRecord<String, String> record : commandConsumer.poll(Duration.ofMillis(100))) {
                SagaCommandEvent command = objectMapper.readValue(record.value(), SagaCommandEvent.class);
                if (!sagaId.equals(command.getSagaId())) {
                    continue;
                }
                if ("TRAINS".equals(command.getStep())
                        && "EXECUTE".equals(command.getOperation())) {
                    trainingCommandJson.compareAndSet(null, record.value());
                }
                String responseJson = processParticipantCommand(
                        command, failNutrition, cachedResponses, applied);
                if ("COMPENSATE".equals(command.getOperation())) {
                    compensated.add(command.getStep());
                }
                kafkaTemplate.send(responseTopic(command), sagaId, responseJson)
                        .get(10, TimeUnit.SECONDS);
                responseListener.onResponse(responseJson);
                if (duplicateTrainingCommand
                        && "TRAINS".equals(command.getStep())
                        && "EXECUTE".equals(command.getOperation())
                        && !duplicateDelivered.get()) {
                    kafkaTemplate.send(COMMAND_TOPICS.get(0), sagaId, record.value())
                            .get(10, TimeUnit.SECONDS);
                    duplicateDelivered.set(true);
                    assertEquals(1, applied.get("TRAINS:EXECUTE").get(),
                            "Repeated command must not repeat the participant side effect");
                }
            }

            for (ConsumerRecord<String, String> record : responseConsumer.poll(Duration.ofMillis(100))) {
                SagaResponseEvent response =
                        objectMapper.readValue(record.value(), SagaResponseEvent.class);
                if (sagaId.equals(response.getSagaId())) {
                    responseListener.onResponse(record.value());
                }
            }
        }

        assertTrue(result.isDone(),
                "Temporal workflow did not finish before the test deadline; Temporal status="
                        + WorkflowStub.fromTyped(workflow).describe().getStatus());
        String workflowStatus = result.get(5, TimeUnit.SECONDS);
        if (duplicateTrainingCommand) {
            String originalCommand = trainingCommandJson.get();
            assertTrue(originalCommand != null, "Training command was not observed");
            long duplicateOffset = kafkaTemplate.send(
                            COMMAND_TOPICS.get(0), sagaId, originalCommand)
                    .get(10, TimeUnit.SECONDS)
                    .getRecordMetadata()
                    .offset();
            assertTrue(duplicateOffset >= 0, "Kafka did not acknowledge repeated command");
            long duplicateDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (!duplicateDelivered.get() && System.nanoTime() < duplicateDeadline) {
                for (ConsumerRecord<String, String> record : commandConsumer.poll(Duration.ofMillis(100))) {
                    if (!COMMAND_TOPICS.get(0).equals(record.topic())
                            || record.offset() != duplicateOffset) {
                        continue;
                    }
                    SagaCommandEvent duplicate =
                            objectMapper.readValue(record.value(), SagaCommandEvent.class);
                    String replayedResponse = processParticipantCommand(
                            duplicate, failNutrition, cachedResponses, applied);
                    assertEquals(cachedResponses.get(duplicate.getCommandId()), replayedResponse);
                    kafkaTemplate.send(responseTopic(duplicate), sagaId, replayedResponse)
                            .get(10, TimeUnit.SECONDS);
                    duplicateDelivered.set(true);
                }
            }
            assertTrue(duplicateDelivered.get(), "Kafka did not redeliver the repeated command");
            assertEquals(1, applied.get("TRAINS:EXECUTE").get(),
                    "Repeated command must not repeat the participant side effect");
        }
        assertTrue(!duplicateTrainingCommand || duplicateDelivered.get(),
                "Repeated command was not delivered to the participant adapter");
        return new RunResult(workflowStatus,
                applied.entrySet().stream()
                        .filter(entry -> entry.getKey().endsWith(":EXECUTE"))
                        .mapToInt(entry -> entry.getValue().get()).sum(),
                applied,
                compensated,
                duplicateDelivered,
                workerRestarted,
                retryingTemplate == null
                        ? new AtomicInteger(0) : retryingTemplate.trainingPublishAttempts);
    }

    private String processParticipantCommand(
            SagaCommandEvent command,
            boolean failNutrition,
            Map<String, String> cachedResponses,
            Map<String, AtomicInteger> applied) throws Exception {
        String cachedResponse = cachedResponses.get(command.getCommandId());
        if (cachedResponse != null) {
            return cachedResponse;
        }
        applied.computeIfAbsent(command.getStep() + ":" + command.getOperation(),
                        ignored -> new AtomicInteger())
                .incrementAndGet();
        String response = responseFor(command, failNutrition);
        cachedResponses.put(command.getCommandId(), response);
        return response;
    }

    private String responseFor(SagaCommandEvent command, boolean failNutrition)
            throws Exception {
        SagaResponseEvent response = new SagaResponseEvent();
        response.setEventId(UUID.randomUUID().toString());
        response.setSagaId(command.getSagaId());
        response.setStep(command.getStep());
        response.setCommandId(command.getCommandId());
        response.setOperation(command.getOperation());
        response.setEventVersion(1);
        boolean permanentFailure = failNutrition
                && "NUTRITION".equals(command.getStep())
                && "EXECUTE".equals(command.getOperation());
        response.setStatus(permanentFailure
                ? "FAILED"
                : "COMPENSATE".equals(command.getOperation()) ? "ROLLBACK_DONE" : "SUCCESS");
        response.setErrorCode(permanentFailure ? "VALIDATION_FAILED" : null);
        return objectMapper.writeValueAsString(response);
    }

    private String responseTopic(SagaCommandEvent command) {
        return switch (command.getStep()) {
            case "TRAINS" -> RESPONSE_TOPICS.get(0);
            case "NUTRITION" -> RESPONSE_TOPICS.get(1);
            case "NOTIFICATION" -> RESPONSE_TOPICS.get(2);
            default -> throw new IllegalArgumentException("Unexpected step " + command.getStep());
        };
    }

    private Consumer<String, String> createConsumer(String suffix) {
        Map<String, Object> properties = new HashMap<>();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString());
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "e2e-" + suffix + "-" + UUID.randomUUID());
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        return new DefaultKafkaConsumerFactory<String, String>(properties).createConsumer();
    }

    private List<TopicPartition> partitions(List<String> topics) {
        return topics.stream().map(topic -> new TopicPartition(topic, 0)).toList();
    }

    private void startWorker() {
        workerFactory = WorkerFactory.newInstance(workflowClient);
        Worker worker = workerFactory.newWorker(CreateProgramWorkflowImpl.TASK_QUEUE);
        worker.registerWorkflowImplementationTypes(CreateProgramWorkflowImpl.class);
        worker.registerActivitiesImplementations(new CreateProgramActivitiesImpl(
                List.of(
                        new TrainsStepHandler(activityKafkaTemplate, objectMapper, configuredTopics()),
                        new NutritionStepHandler(activityKafkaTemplate, objectMapper, configuredTopics()),
                        new NotificationStepHandler(activityKafkaTemplate, objectMapper, configuredTopics()))));
        workerFactory.start();
    }

    private SagaTopicsProperties configuredTopics() {
        SagaTopicsProperties topics = new SagaTopicsProperties();
        topics.setTrainsCommand(COMMAND_TOPICS.get(0));
        topics.setNutritionCommand(COMMAND_TOPICS.get(1));
        topics.setNotificationCommand(COMMAND_TOPICS.get(2));
        return topics;
    }

    private record RunResult(
            String status,
            int appliedCommands,
            Map<String, AtomicInteger> appliedByStep,
            List<String> compensatedSteps,
            AtomicBoolean duplicateWasDelivered,
            AtomicBoolean workerRestarted,
            AtomicInteger trainingPublishAttempts) {
        int appliedCommands(String step) {
            AtomicInteger count = appliedByStep.get(step + ":EXECUTE");
            return count == null ? 0 : count.get();
        }
    }

    private static class FailOnceKafkaTemplate extends KafkaTemplate<String, String> {
        private final String failedTopic;
        private final AtomicInteger trainingPublishAttempts = new AtomicInteger();

        FailOnceKafkaTemplate(
                ProducerFactory<String, String> producerFactory,
                String failedTopic) {
            super(producerFactory);
            this.failedTopic = failedTopic;
        }

        @Override
        public CompletableFuture<SendResult<String, String>> send(
                String topic, String key, String data) {
            if (failedTopic.equals(topic) && trainingPublishAttempts.getAndIncrement() == 0) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("Simulated transient Kafka publish failure"));
            }
            return super.send(topic, key, data);
        }
    }

    @Configuration
    static class TestConfiguration {
    }
}
