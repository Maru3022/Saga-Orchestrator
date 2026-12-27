package org.example.config;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.common.KeyValues;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.support.micrometer.KafkaListenerObservation;
import org.springframework.kafka.support.micrometer.KafkaListenerObservationConvention;
import org.springframework.kafka.support.micrometer.KafkaRecordReceiverContext;
import org.springframework.kafka.support.micrometer.KafkaRecordSenderContext;
import org.springframework.kafka.support.micrometer.KafkaTemplateObservation;
import org.springframework.kafka.support.micrometer.KafkaTemplateObservationConvention;

/**
 * Adds the saga correlation id to Kafka spans. Saga records are keyed by correlation id;
 * the user.created event is an exception because its key is the user id while eventId is
 * the correlation id.
 */
public final class SagaKafkaObservationConventions {

    public static final String CORRELATION_ID = "saga.correlation_id";
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    public static final KafkaTemplateObservationConvention TEMPLATE =
            new KafkaTemplateObservation.DefaultKafkaTemplateObservationConvention() {
                @Override
                public KeyValues getHighCardinalityKeyValues(KafkaRecordSenderContext context) {
                    return correlationId(context.getRecord().key());
                }
            };

    public static final KafkaListenerObservationConvention LISTENER =
            new KafkaListenerObservation.DefaultKafkaListenerObservationConvention() {
                @Override
                public KeyValues getHighCardinalityKeyValues(KafkaRecordReceiverContext context) {
                    ConsumerRecord<?, ?> record = context.getRecord();
                    if (record.topic().equals("user.created") || record.topic().endsWith(".user.created")) {
                        String eventCorrelationId = userCreatedCorrelationId(record.value());
                        if (eventCorrelationId != null) {
                            return KeyValues.of(CORRELATION_ID, eventCorrelationId);
                        }
                    }
                    return correlationId(record.key());
                }
            };

    private SagaKafkaObservationConventions() {
    }

    private static String userCreatedCorrelationId(Object value) {
        if (!(value instanceof String payload) || payload.isBlank()) {
            return null;
        }
        try {
            JsonNode event = OBJECT_MAPPER.readTree(payload);
            String correlationId = event.path("correlationId").asText(null);
            if (correlationId == null || correlationId.isBlank()) {
                correlationId = event.path("eventId").asText(null);
            }
            return correlationId == null || correlationId.isBlank() ? null : correlationId;
        } catch (JsonProcessingException ignored) {
            // Fall back to the Kafka record key when the payload is not valid event JSON.
            return null;
        }
    }

    private static KeyValues correlationId(Object key) {
        return key == null ? KeyValues.empty() : KeyValues.of(CORRELATION_ID, key.toString());
    }
}
