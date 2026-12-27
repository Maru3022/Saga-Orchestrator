package org.example.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.example.model.OutboxEvent;
import org.example.model.SagaInstance;
import org.example.model.SagaState;
import org.example.repository.OutboxEventRepository;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class SagaOutboxService {

    private final OutboxEventRepository repository;
    private final ObjectMapper objectMapper;
    private final ApplicationEventPublisher eventPublisher;

    public SagaOutboxService(OutboxEventRepository repository,
                             ObjectMapper objectMapper,
                             ApplicationEventPublisher eventPublisher) {
        this.repository = repository;
        this.objectMapper = objectMapper;
        this.eventPublisher = eventPublisher;
    }

    @Transactional
    public OutboxEvent createForSagaInstance(String eventType,
                                             SagaInstance sagaInstance,
                                             SagaState sagaState) {
        try {
            String payload = objectMapper.writeValueAsString(sagaInstance);
            String aggregateType = "SagaInstance";
            OutboxEvent event = new OutboxEvent(
                    sagaInstance.getCorrelationId(),
                    sagaInstance.getId(),
                    aggregateType,
                    sagaInstance.getCorrelationId(),
                    eventType,
                    payload,
                    "outbox.event." + aggregateType);
            OutboxEvent saved = repository.save(event);
            eventPublisher.publishEvent(new SagaOutboxCommittedEvent(sagaState));
            return saved;
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialize outbox event", e);
        }
    }
}
