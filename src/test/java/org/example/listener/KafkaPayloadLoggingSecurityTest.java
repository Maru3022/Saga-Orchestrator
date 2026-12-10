package org.example.listener;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.example.service.SagaOrchestrator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.kafka.support.Acknowledgment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

@ExtendWith(OutputCaptureExtension.class)
class KafkaPayloadLoggingSecurityTest {

    @Test
    void userCreatedEventLogsExcludeUserIdentifiersAndEmail(CapturedOutput output) {
        UserCreatedListener listener = new UserCreatedListener(
                mock(SagaOrchestrator.class), new ObjectMapper(), null);

        listener.onUserCreated(
                """
                {
                  "correlationId": "correlation-123",
                  "userId": "private-user-456",
                  "email": "private@example.test"
                }
                """,
                0,
                1L,
                mock(Acknowledgment.class));

        assertThat(output).contains("correlationId=correlation-123");
        assertThat(output).doesNotContain("private-user-456", "private@example.test");
    }

    @Test
    void malformedSagaResponseDoesNotWriteRawPayloadToLogs(CapturedOutput output) {
        SagaResponseListener listener = new SagaResponseListener(
                mock(SagaOrchestrator.class), new ObjectMapper(), null);
        String payload = "{\"email\":\"private@example.test\",\"token\":\"private-token-value\"}";

        listener.onResponse(payload);

        assertThat(output).contains("Failed to process saga response");
        assertThat(output).doesNotContain("private@example.test", "private-token-value", payload);
    }
}
