package org.example.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.model.OutboxEvent;
import org.example.repository.OutboxRepository;
import org.springframework.data.domain.PageRequest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;

@Slf4j
@Service
@RequiredArgsConstructor
public class OutboxPublisher {

    private final OutboxRepository outboxRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    @Scheduled(fixedDelayString = "${saga.outbox.publish-delay-ms:1000}")
    public void publishPendingEvents() {
        List<OutboxEvent> pendingEvents = outboxRepository.findByStatus(
                OutboxEvent.OutboxStatus.PENDING, PageRequest.of(0, 50));

        if (pendingEvents.isEmpty()) {
            return;
        }

        log.debug("Found {} pending outbox events", pendingEvents.size());

        for (OutboxEvent event : pendingEvents) {
            try {
                kafkaTemplate.send(event.getTopic(), event.getCorrelationId(), event.getPayload()).get();
                outboxRepository.markAsPublished(event.getId(), Instant.now());
                log.debug("Successfully published outbox event: {}", event.getId());
            } catch (Exception e) {
                outboxRepository.markAsFailed(event.getId(), e.getMessage());
                log.error("Failed to publish outbox event: {}", event.getId(), e);
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    @Scheduled(cron = "${saga.outbox.cleanup-cron:0 0 * * * *}") // Every hour
    public void cleanupPublishedEvents() {
        Instant before = Instant.now().minus(24, ChronoUnit.HOURS);
        outboxRepository.deleteOldPublishedEvents(before);
        log.info("Cleaned up old published outbox events before {}", before);
    }
}
