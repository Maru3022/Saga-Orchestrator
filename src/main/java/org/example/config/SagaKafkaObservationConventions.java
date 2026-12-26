package org.example.config;

import io.micrometer.common.KeyValues;
import org.springframework.kafka.support.micrometer.KafkaListenerObservation;
import org.springframework.kafka.support.micrometer.KafkaListenerObservationConvention;
import org.springframework.kafka.support.micrometer.KafkaRecordReceiverContext;
import org.springframework.kafka.support.micrometer.KafkaRecordSenderContext;
import org.springframework.kafka.support.micrometer.KafkaTemplateObservation;
import org.springframework.kafka.support.micrometer.KafkaTemplateObservationConvention;

/**
 * Adds the saga correlation id (every saga record is keyed by it) to Kafka producer/consumer spans,
 * so a trace can be found by correlationId.
 */
public final class SagaKafkaObservationConventions {

    public static final String CORRELATION_ID = "saga.correlation_id";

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
                    return correlationId(context.getRecord().key());
                }
            };

    private SagaKafkaObservationConventions() {
    }

    private static KeyValues correlationId(Object key) {
        return key == null ? KeyValues.empty() : KeyValues.of(CORRELATION_ID, key.toString());
    }
}
