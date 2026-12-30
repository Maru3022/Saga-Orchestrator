package org.example.service;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.example.model.OutboxEvent;
import org.example.repository.OutboxEventRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class SagaOutboxPublisherTest {

    @Mock
    private OutboxEventRepository repository;

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    private SagaOutboxPublisher publisher;
    private SimpleMeterRegistry meterRegistry;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        publisher = new SagaOutboxPublisher(repository, kafkaTemplate, 10, 1000, meterRegistry);
    }

    @Test
    void publishesPendingEventWithStableKeyAndDeduplicationHeaders() {
        UUID sagaId = UUID.randomUUID();
        OutboxEvent event = new OutboxEvent(
                "correlation-1", sagaId, "SagaInstance", "aggregate-1",
                "CREATE_PROGRAM_REQUESTED", "{\"sagaId\":\"correlation-1\"}",
                "outbox.event.SagaInstance");
        when(repository.lockPendingBatch(10)).thenReturn(List.of(event));
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.<SendResult<String, String>>completedFuture(null));

        publisher.publishPending();

        ArgumentCaptor<ProducerRecord<String, String>> captor =
                ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaTemplate).send(captor.capture());
        ProducerRecord<String, String> record = captor.getValue();

        assertEquals("outbox.event.SagaInstance", record.topic());
        assertEquals("aggregate-1", record.key());
        assertArrayEquals(event.getId().toString().getBytes(StandardCharsets.UTF_8),
                record.headers().lastHeader("event-id").value());
        assertArrayEquals("CREATE_PROGRAM_REQUESTED".getBytes(StandardCharsets.UTF_8),
                record.headers().lastHeader("event-type").value());
        assertEquals("PUBLISHED", event.getStatus());
        assertEquals(null, event.getLastError());
    }

    @Test
    void exportsPendingAndFailedOutboxQueueMetrics() {
        when(repository.lockPendingBatch(10)).thenReturn(List.of());
        when(repository.countByStatus("PENDING")).thenReturn(7L);
        when(repository.countByStatus("FAILED")).thenReturn(2L);

        publisher.publishPending();

        assertEquals(7.0, meterRegistry.get("saga_outbox_events_pending").gauge().value());
        assertEquals(2.0, meterRegistry.get("saga_outbox_events_failed").gauge().value());
    }

    @Test
    void marksEventFailedAfterConfiguredMaximumAttempts() {
        OutboxEvent event = new OutboxEvent(
                "correlation-2", UUID.randomUUID(), "SagaInstance", "aggregate-2",
                "CREATE_PROGRAM_REQUESTED", "{\"sagaId\":\"correlation-2\"}",
                "outbox.event.SagaInstance");
        when(repository.lockPendingBatch(10)).thenReturn(List.of(event));
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.<SendResult<String, String>>failedFuture(
                        new IllegalStateException("broker unavailable")));

        publisher.publishPending();
        assertEquals("PENDING", event.getStatus());
        publisher.publishPending();
        assertEquals("PENDING", event.getStatus());
        publisher.publishPending();

        assertEquals(3, event.getRetryCount());
        assertEquals("FAILED", event.getStatus());
        assertEquals("broker unavailable", event.getLastError());
    }
}
