package config;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.tracing.Tracer;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.example.SagaOrchestratorApplication;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.ActiveProfiles;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(classes = SagaOrchestratorApplication.class, properties = {
        "management.tracing.sampling.probability=1.0",
        "management.otlp.tracing.endpoint=http://127.0.0.1:1/v1/traces"
})
@AutoConfigureObservability(metrics = false)
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 1, topics = {"saga.cabinet.compensate"})
class KafkaTracePropagationTest {

    private static final String TOPIC = "saga.cabinet.compensate";

    @Autowired
    private KafkaTemplate<String, String> sagaKafkaTemplate;

    @Autowired
    private ObservationRegistry observationRegistry;

    @Autowired
    private Tracer tracer;

    @Autowired
    private EmbeddedKafkaBroker broker;

    @Autowired
    private KafkaListenerEndpointRegistry listenerRegistry;

    @Test
    void sagaCommandCarriesW3cTraceContextOfCallingSpan() throws Exception {
        AtomicReference<String> traceId = new AtomicReference<>();

        Observation.createNotStarted("saga.test", observationRegistry).observeChecked(() -> {
            traceId.set(tracer.currentSpan().context().traceId());
            sagaKafkaTemplate.send(TOPIC, "corr-trace", "{}").get();
            return null;
        });

        Map<String, Object> props = KafkaTestUtils.consumerProps("trace-check", "false", broker);
        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(
                props, new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            broker.consumeFromAnEmbeddedTopic(consumer, TOPIC);
            ConsumerRecord<String, String> record = KafkaTestUtils.getSingleRecord(consumer, TOPIC, Duration.ofSeconds(10));
            Header traceparent = record.headers().lastHeader("traceparent");

            assertThat(traceparent).isNotNull();
            assertThat(new String(traceparent.value(), StandardCharsets.UTF_8)).contains(traceId.get());
        }
    }

    @Test
    void sagaListenersCreateConsumerObservations() {
        assertThat(listenerRegistry.getListenerContainers()).isNotEmpty();
        for (MessageListenerContainer container : listenerRegistry.getListenerContainers()) {
            assertThat(container.getContainerProperties().isObservationEnabled()).isTrue();
        }
    }
}
