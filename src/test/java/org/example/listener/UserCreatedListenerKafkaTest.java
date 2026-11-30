package org.example.listener;

import org.example.model.UserCreatedEvent;
import org.example.service.SagaOrchestrator;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.ActiveProfiles;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

/**
 * Регрессионный тест для P1: объектный JSON в user.created должен доходить до листенера.
 * Ранее на sagaKafkaListenerContainerFactory стоял JsonMessageConverter, из-за чего JSON-объект
 * не мог быть сконвертирован в @Payload String и падал с ConversionException ДО вызова саги.
 */
@SpringBootTest
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 1, topics = {"user.created"})
class UserCreatedListenerKafkaTest {

    @Autowired
    private KafkaTemplate<String, String> sagaKafkaTemplate;

    @MockBean
    private SagaOrchestrator sagaOrchestrator;

    @Test
    void jsonUserCreatedPayloadReachesSaga() {
        String payload = "{\"eventId\":\"11111111-1111-1111-1111-111111111111\","
                + "\"userId\":\"22222222-2222-2222-2222-222222222222\","
                + "\"username\":\"p1-regression\",\"email\":\"p1@example.com\","
                + "\"fullName\":\"P1 Regression\",\"occurredAt\":1795296733097}";

        sagaKafkaTemplate.send("user.created", payload);

        verify(sagaOrchestrator, timeout(15000)).startSaga(any(UserCreatedEvent.class));
    }
}
