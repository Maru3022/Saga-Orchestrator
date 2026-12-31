package service.handlers;

import org.example.config.SagaTopicsProperties;
import org.example.model.SagaState;
import org.example.repository.SagaInstanceRepository;
import org.example.repository.SagaStateRepository;
import org.example.service.SagaOrchestrator;
import org.example.service.handlers.StepHandler;
import org.example.service.handlers.UserStepHandler;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.PlatformTransactionManager;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class UserStepHandlerTest {

    @Test
    @SuppressWarnings("unchecked")
    void programTimeoutAtUserStepDoesNotRequestAccountDeletion() {
        SagaStateRepository stateRepository = mock(SagaStateRepository.class);
        KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
        StepHandler notification = mock(StepHandler.class);
        when(notification.getStepName()).thenReturn("NOTIFICATION");
        SagaOrchestrator orchestrator = new SagaOrchestrator(mock(SagaInstanceRepository.class), stateRepository,
                kafkaTemplate, new com.fasterxml.jackson.databind.ObjectMapper(),
                List.of(new UserStepHandler(), notification), mock(SagaTopicsProperties.class),
                mock(PlatformTransactionManager.class));

        SagaState state = new SagaState("program", Map.of("userId", "existing-user"));
        state.setSagaId("saga-u");
        state.setCurrentStep(UserStepHandler.STEP);
        when(stateRepository.findById("saga-u")).thenReturn(Optional.of(state));
        when(stateRepository.tryLock("saga-u")).thenReturn(Optional.of("lock-token"));

        orchestrator.failAndRollback(state, "timeout");

        assertEquals(SagaState.STATUS_FAILED, state.getStatus());
        assertEquals(List.of(), state.getCompensationPending());
        verify(notification, never()).processRollback(any());
        verifyNoInteractions(kafkaTemplate);
    }
}
