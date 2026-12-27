package integration;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.example.SagaOrchestratorApplication;
import org.example.model.CabinetResponseEvent;
import org.example.service.SagaOrchestrator;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.ActiveProfiles;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@SpringBootTest(classes = SagaOrchestratorApplication.class, properties = {
        "saga.timeout-check-initial-delay-ms=3600000",
        "saga.timeout-check-interval-ms=3600000"
})
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 1, topics = {"saga.cabinet.response", "saga.cabinet.response.DLT"})
class ResponseListenerRetryIT {

    private static final String TOPIC = "saga.cabinet.response";
    private static final String DLT = "saga.cabinet.response.DLT";

    @MockitoBean
    private SagaOrchestrator orchestrator;
    @Autowired
    private KafkaTemplate<String, String> sagaKafkaTemplate;
    @Autowired
    private EmbeddedKafkaBroker broker;

    @Test
    void transientProcessingErrorIsRetriedInsteadOfDropped() {
        String correlationId = UUID.randomUUID().toString();
        doThrow(new IllegalStateException("db down")).doNothing().when(orchestrator).handleCabinetResponse(any());

        sagaKafkaTemplate.send(TOPIC, correlationId,
                "{\"correlationId\":\"" + correlationId + "\",\"userId\":\"u\",\"success\":true}");

        verify(orchestrator, timeout(15_000).times(2)).handleCabinetResponse(any(CabinetResponseEvent.class));
        assertThat(dltRecords(correlationId, Duration.ofSeconds(3))).isEmpty();
    }

    @Test
    void poisonMessageEndsInDeadLetterTopic() {
        String key = UUID.randomUUID().toString();

        sagaKafkaTemplate.send(TOPIC, key, "{not-json");

        assertThat(dltRecords(key, Duration.ofSeconds(20))).extracting(ConsumerRecord::value).containsExactly("{not-json");
        verify(orchestrator, never()).handleCabinetResponse(any());
    }

    private java.util.List<ConsumerRecord<String, String>> dltRecords(String key, Duration wait) {
        Map<String, Object> props = KafkaTestUtils.consumerProps("dlt-" + UUID.randomUUID(), "false", broker);
        props.put("auto.offset.reset", "earliest");
        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(props,
                new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            broker.consumeFromAnEmbeddedTopic(consumer, DLT);
            java.util.List<ConsumerRecord<String, String>> found = new java.util.ArrayList<>();
            long until = System.currentTimeMillis() + wait.toMillis();
            while (System.currentTimeMillis() < until && found.isEmpty()) {
                consumer.poll(Duration.ofMillis(300)).forEach(r -> {
                    if (key.equals(r.key())) {
                        found.add(r);
                    }
                });
            }
            return found;
        }
    }
}
