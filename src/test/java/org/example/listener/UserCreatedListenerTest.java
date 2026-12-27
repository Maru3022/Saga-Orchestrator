package org.example.listener;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.example.model.UserCreatedEvent;
import org.example.service.SagaOrchestrator;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.Acknowledgment;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class UserCreatedListenerTest {

    // Keep the manual-ack contract explicit: failed events must remain eligible for retry.

    private final SagaOrchestrator orchestrator = mock(SagaOrchestrator.class);
    private final Acknowledgment acknowledgment = mock(Acknowledgment.class);
    private final UserCreatedListener listener =
            new UserCreatedListener(orchestrator, new ObjectMapper());

    @Test
    void processesValidUserCreatedEventAndAcknowledgesOnlyAfterSuccess() {
        String payload = """
                {
                  "eventId": "correlation-123",
                  "userId": "user-123",
                  "username": "test-user",
                  "email": "test@example.com",
                  "fullName": "Test User",
                  "success": true
                }
                """;

        listener.onUserCreated(payload, 0, 42L, acknowledgment);

        verify(orchestrator).startSaga(any(UserCreatedEvent.class));
        verify(acknowledgment).acknowledge();
    }

    @Test
    void failedEventProcessingIsRethrownForKafkaRetryAndIsNotAcknowledged() {
        doThrow(new IllegalStateException("downstream unavailable"))
                .when(orchestrator).startSaga(any(UserCreatedEvent.class));

        String payload = """
                {
                  "eventId": "correlation-456",
                  "userId": "user-456",
                  "email": "private@example.com",
                  "success": true
                }
                """;

        assertThrows(IllegalStateException.class,
                () -> listener.onUserCreated(payload, 1, 43L, acknowledgment));

        verify(acknowledgment, never()).acknowledge();
    }

    @Test
    void malformedPayloadIsNotAcknowledgedAndIsRethrownForRetry() {
        assertThrows(IllegalStateException.class,
                () -> listener.onUserCreated("{not-json", 0, 44L, acknowledgment));

        verifyNoInteractions(orchestrator);
        verify(acknowledgment, never()).acknowledge();
    }
}
