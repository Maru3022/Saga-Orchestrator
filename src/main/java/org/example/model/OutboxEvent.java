package org.example.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.PrePersist;
import jakarta.persistence.Table;
import org.hibernate.annotations.ColumnTransformer;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "outbox_events")
public class OutboxEvent {

    @Id
    @Column(name = "id", nullable = false)
    private UUID id;

    @Column(name = "correlation_id", nullable = false, length = 36)
    private String correlationId;

    @Column(name = "saga_id", nullable = false)
    private UUID sagaId;

    @Column(name = "aggregate_type", nullable = false, length = 100)
    private String aggregateType;

    @Column(name = "aggregate_id", nullable = false, length = 100)
    private String aggregateId;

    @Column(name = "event_type", nullable = false, length = 100)
    private String eventType;

    @ColumnTransformer(write = "cast(? as jsonb)")
    @Column(name = "payload", nullable = false, columnDefinition = "jsonb")
    private String payload;

    @Column(name = "topic", nullable = false, length = 255)
    private String topic;

    @Column(name = "status", nullable = false, length = 20)
    private String status;

    @Column(name = "retry_count", nullable = false)
    private Integer retryCount;

    @Column(name = "max_retries", nullable = false)
    private Integer maxRetries;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "published_at")
    private Instant publishedAt;

    @Column(name = "last_error", columnDefinition = "TEXT")
    private String lastError;

    protected OutboxEvent() {
    }

    public OutboxEvent(String correlationId,
                       UUID sagaId,
                       String aggregateType,
                       String aggregateId,
                       String eventType,
                       String payload,
                       String topic) {
        this.id = UUID.randomUUID();
        this.correlationId = correlationId;
        this.sagaId = sagaId;
        this.aggregateType = aggregateType;
        this.aggregateId = aggregateId;
        this.eventType = eventType;
        this.payload = payload;
        this.topic = topic;
        this.status = "PENDING";
        this.retryCount = 0;
        this.maxRetries = 3;
        this.createdAt = Instant.now();
    }

    @PrePersist
    protected void prepareDefaults() {
        if (id == null) id = UUID.randomUUID();
        if (status == null) status = "PENDING";
        if (retryCount == null) retryCount = 0;
        if (maxRetries == null) maxRetries = 3;
        if (createdAt == null) createdAt = Instant.now();
    }

    public void markPublished() {
        this.status = "PUBLISHED";
        this.publishedAt = Instant.now();
        this.lastError = null;
    }

    public void recordPublishFailure(Throwable failure) {
        this.retryCount = (this.retryCount == null ? 0 : this.retryCount) + 1;
        Throwable rootCause = failure;
        while (rootCause != null && rootCause.getCause() != null
                && (rootCause instanceof java.util.concurrent.ExecutionException
                || rootCause instanceof java.util.concurrent.CompletionException)) {
            rootCause = rootCause.getCause();
        }
        String message = rootCause == null ? "Unknown Kafka publishing failure" : rootCause.getMessage();
        if (message == null || message.isBlank()) {
            message = rootCause == null ? "Unknown Kafka publishing failure" : rootCause.getClass().getSimpleName();
        }
        this.lastError = message.length() > 2000 ? message.substring(0, 2000) : message;
        if (this.retryCount >= (this.maxRetries == null ? 3 : this.maxRetries)) {
            this.status = "FAILED";
        }
    }

    public UUID getId() { return id; }
    public String getCorrelationId() { return correlationId; }
    public UUID getSagaId() { return sagaId; }
    public String getAggregateType() { return aggregateType; }
    public String getAggregateId() { return aggregateId; }
    public String getEventType() { return eventType; }
    public String getPayload() { return payload; }
    public String getTopic() { return topic; }
    public String getStatus() { return status; }
    public Integer getRetryCount() { return retryCount; }
    public Integer getMaxRetries() { return maxRetries; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getPublishedAt() { return publishedAt; }
    public String getLastError() { return lastError; }
}
