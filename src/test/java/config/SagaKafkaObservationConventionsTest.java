package config;

import io.micrometer.common.KeyValue;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.example.config.SagaKafkaObservationConventions;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.micrometer.KafkaRecordReceiverContext;
import org.springframework.kafka.support.micrometer.KafkaRecordSenderContext;

import static org.assertj.core.api.Assertions.assertThat;

class SagaKafkaObservationConventionsTest {

    @Test
    void producerSpanCarriesCorrelationIdFromRecordKey() {
        KafkaRecordSenderContext context = new KafkaRecordSenderContext(
                new ProducerRecord<>("saga.cabinet.compensate", "corr-1", "{}"), "sagaKafkaTemplate", () -> "cluster");

        assertThat(SagaKafkaObservationConventions.TEMPLATE.getHighCardinalityKeyValues(context))
                .contains(KeyValue.of(SagaKafkaObservationConventions.CORRELATION_ID, "corr-1"));
    }

    @Test
    void consumerSpanCarriesCorrelationIdFromRecordKey() {
        KafkaRecordReceiverContext context = new KafkaRecordReceiverContext(
                new ConsumerRecord<>("saga.cabinet.response", 0, 0L, "corr-2", "{}"), "listener", () -> "cluster");

        assertThat(SagaKafkaObservationConventions.LISTENER.getHighCardinalityKeyValues(context))
                .contains(KeyValue.of(SagaKafkaObservationConventions.CORRELATION_ID, "corr-2"));
    }

    @Test
    void recordWithoutKeyHasNoCorrelationTag() {
        KafkaRecordSenderContext context = new KafkaRecordSenderContext(
                new ProducerRecord<>("t", null, "{}"), "sagaKafkaTemplate", () -> "cluster");

        assertThat(SagaKafkaObservationConventions.TEMPLATE.getHighCardinalityKeyValues(context)).isEmpty();
    }
}
