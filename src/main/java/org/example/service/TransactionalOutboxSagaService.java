package org.example.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.example.model.SagaInstance;
import org.example.model.SagaState;
import org.example.model.SagaStatus;
import org.example.model.SagaStep;
import org.example.repository.SagaInstanceRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Map;
import java.util.Objects;
import java.util.UUID;

@Service
public class TransactionalOutboxSagaService {

    private final SagaInstanceRepository sagaInstanceRepository;
    private final SagaOutboxService sagaOutboxService;
    private final ObjectMapper objectMapper;

    public TransactionalOutboxSagaService(SagaInstanceRepository sagaInstanceRepository,
                                          SagaOutboxService sagaOutboxService,
                                          ObjectMapper objectMapper) {
        this.sagaInstanceRepository = sagaInstanceRepository;
        this.sagaOutboxService = sagaOutboxService;
        this.objectMapper = objectMapper;
    }

    @Transactional
    public SagaState startSagaWithOutbox(String sagaType,
                                         Map<String, Object> payload,
                                         String ownerId) {
        if (ownerId == null || ownerId.isBlank()) {
            throw new IllegalArgumentException("Authenticated user identity is required");
        }
        if (payload == null) {
            throw new IllegalArgumentException("Saga payload is required");
        }

        SagaState state = new SagaState(sagaType, payload);
        state.setOwnerId(ownerId);
        state.setCurrentStep(SagaStep.CREATE_USER.name());

        try {
            String serializedPayload = objectMapper.writeValueAsString(payload);
            String email = Objects.toString(payload.getOrDefault(
                    "email", payload.getOrDefault("userEmail", "")), "");
            SagaInstance instance = SagaInstance.builder()
                    .id(UUID.randomUUID())
                    .correlationId(state.getSagaId())
                    .userId(ownerId)
                    .userEmail(email)
                    .sagaPayload(serializedPayload)
                    .state(SagaStatus.STARTED)
                    .currentStep(SagaStep.CREATE_USER)
                    .retryCount(0)
                    .maxRetries(3)
                    .userCreatedBySaga(true)
                    .build();

            // Flush the business row before inserting the FK-dependent outbox row.
            SagaInstance saved = sagaInstanceRepository.saveAndFlush(instance);
            sagaOutboxService.createForSagaInstance("CREATE_PROGRAM_REQUESTED", saved, state);
            return state;
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Saga payload cannot be serialized", e);
        }
    }
}
