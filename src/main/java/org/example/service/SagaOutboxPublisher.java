package org.example.service;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.example.model.OutboxEvent;
import org.example.repository.OutboxEventRepository;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Component
@Slf4j
public class SagaOutboxPublisher {

    private final OutboxEventRepository repository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final int batchSize;
    private final long sendTimeoutMs;

    public SagaOutboxPublisher(
            OutboxEventRepository repository,
            @Qualifier("sagaKafkaTemplate") KafkaTemplate<String, String> kafkaTemplate,
            @Value("${saga.outbox.batch-size:50}") int batchSize,
            @Value("${saga.outbox.send-timeout-ms:10000}") long sendTimeoutMs) {
        this.repository = repository;
        this.kafkaTemplate = kafkaTemplate;
        this.batchSize = Math.max(1, batchSize);
        this.sendTimeoutMs = Math.max(1, sendTimeoutMs);
    }

    /**
     * Publishes committed outbox rows. PostgreSQL SKIP LOCKED lets multiple
     * orchestrator replicas claim disjoint batches without a shared scheduler lock.
     *
     * The database transaction is intentionally held until Kafka acknowledges
     * each record. This provides retryable at-least-once delivery; a process crash
     * after Kafka acknowledgement but before the DB commit can still duplicate a
     * message, so consumers must deduplicate using the event-id header.
     */
    @Scheduled(fixedDelayString = "${saga.outbox.poll-interval-ms:1000}")
    @Transactional
    public void publishPending() {
        List<OutboxEvent> pending = repository.lockPendingBatch(batchSize);
        for (OutboxEvent event : pending) {
            ProducerRecord<String, String> record = new ProducerRecord<>(
                    event.getTopic(), event.getAggregateId(), event.getPayload());
            addHeader(record, "event-id", event.getId().toString());
            addHeader(record, "event-type", event.getEventType());
            addHeader(record, "aggregate-type", event.getAggregateType());
            addHeader(record, "correlation-id", event.getCorrelationId());

            try {
                kafkaTemplate.send(record).get(sendTimeoutMs, TimeUnit.MILLISECONDS);
                event.markPublished();
                log.info("Published Saga outbox event id={}, type={}, topic={}",
                        event.getId(), event.getEventType(), event.getTopic());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.warn("Interrupted while publishing Saga outbox event {}; it remains pending",
                        event.getId());
                return;
            } catch (ExecutionException | TimeoutException | RuntimeException e) {
                event.recordPublishFailure(e);
                log.error("Failed to publish Saga outbox event id={}, retry={}/{}, status={}",
                        event.getId(), event.getRetryCount(), event.getMaxRetries(),
                        event.getStatus(), e);
            }
        }
    }

    private static void addHeader(ProducerRecord<String, String> record, String name, String value) {
        record.headers().add(name, value.getBytes(StandardCharsets.UTF_8));
    }
}
