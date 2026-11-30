package org.example.service;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.example.model.NotificationResponseEvent;
import org.example.model.SagaInstance;
import org.example.model.SagaStatus;
import org.example.model.SagaStep;
import org.example.repository.SagaInstanceRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.ActiveProfiles;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Интеграционные тесты Saga Timeout (P1: Saga Reliability Hardening, Задача 1).
 *
 * <p>Покрывают реальные сценарии:
 * <ul>
 *   <li>просроченная сага → компенсация ровно один раз (защита от повторного запуска);</li>
 *   <li>успешно завершённая сага (COMPLETED) не компенсируется;</li>
 *   <li>гонка «timeout vs поздний SUCCESS-ответ»: победа timeout не откатывается ответом;</li>
 *   <li>компенсация промежуточного шага (CREATE_CABINET) откатывает в обратном порядке;</li>
 *   <li>дедлайн хранится в БД → состояние переживает «рестарт» (повторное сканирование видит его).</li>
 * </ul>
 */
@SpringBootTest
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 1, topics = {
        "user.created", "user.created.DLT",
        "saga.notification.send", "saga.cabinet.create", "saga.nutrition.calculate",
        "saga.notification.compensate", "saga.cabinet.compensate", "saga.user.compensate"})
class SagaInstanceTimeoutIntegrationTest {

    @Autowired
    private SagaInstanceRepository sagaInstanceRepository;

    @Autowired
    private SagaInstanceTimeoutMonitor timeoutMonitor;

    @Autowired
    private SagaOrchestrator sagaOrchestrator;

    @Autowired
    private OutboxPublisher outboxPublisher;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

    private SagaInstance persistSaga(SagaStatus state, SagaStep step, Instant deadline) {
        return sagaInstanceRepository.saveAndFlush(SagaInstance.builder()
                .id(UUID.randomUUID())
                .correlationId(UUID.randomUUID().toString())
                .userId("user-timeout")
                .userEmail("user-timeout@example.com")
                .sagaPayload("{\"correlationId\":\"x\",\"userId\":\"user-timeout\",\"email\":\"user-timeout@example.com\"}")
                .state(state)
                .currentStep(step)
                .deadlineAt(deadline)
                .retryCount(0)
                .maxRetries(3)
                .build());
    }

    @Test
    void overdueSagaIsCompensatedExactlyOnce() {
        Instant past = Instant.now().minusSeconds(300);
        SagaInstance saga = persistSaga(SagaStatus.USER_CREATED, SagaStep.SEND_NOTIFICATION, past);

        timeoutMonitor.scanOverdueSagas();
        outboxPublisher.publishPendingEvents();

        SagaInstance compensated = sagaInstanceRepository.findById(saga.getId()).orElseThrow();
        assertThat(compensated.getState()).isEqualTo(SagaStatus.COMPENSATED);
        assertThat(compensated.getDeadlineAt()).isNull();
        assertThat(compensated.getCompletedAt()).isNotNull();

        // Повторное сканирование (эмуляция следующего цикла / рестарта) не компенсирует ещё раз.
        assertThat(sagaInstanceRepository
                .findByStateInAndDeadlineAtBefore(SagaStatus.awaitingResponseStatuses(), Instant.now()))
                .noneMatch(s -> s.getId().equals(saga.getId()));
        timeoutMonitor.scanOverdueSagas();
        assertThat(sagaInstanceRepository.findById(saga.getId()).orElseThrow().getState())
                .isEqualTo(SagaStatus.COMPENSATED);

        String message = awaitCompensationMessage("saga.user.compensate", saga.getCorrelationId());
        assertThat(message).isNotNull();
        assertThat(message).contains("DELETE_USER");
    }

    @Test
    void completedSagaIsNeverCompensated() {
        Instant past = Instant.now().minusSeconds(300);
        SagaInstance completed = persistSaga(SagaStatus.COMPLETED, SagaStep.CALCULATE_NUTRITION, past);

        timeoutMonitor.scanOverdueSagas();

        SagaInstance after = sagaInstanceRepository.findById(completed.getId()).orElseThrow();
        assertThat(after.getState()).isEqualTo(SagaStatus.COMPLETED);
        assertThat(after.getErrorMessage()).isNull();
    }

    @Test
    void lateSuccessResponseCannotOverrideTimeoutCompensation() {
        Instant past = Instant.now().minusSeconds(300);
        SagaInstance saga = persistSaga(SagaStatus.USER_CREATED, SagaStep.SEND_NOTIFICATION, past);

        timeoutMonitor.scanOverdueSagas();
        outboxPublisher.publishPendingEvents();
        assertThat(sagaInstanceRepository.findById(saga.getId()).orElseThrow().getState())
                .isEqualTo(SagaStatus.COMPENSATED);

        // Поздний успешный ответ приходит ПОСЛЕ компенсации: guard должен его отбросить.
        sagaOrchestrator.handleNotificationResponse(NotificationResponseEvent.builder()
                .correlationId(saga.getCorrelationId())
                .userId("user-timeout")
                .success(true)
                .build());

        SagaInstance after = sagaInstanceRepository.findById(saga.getId()).orElseThrow();
        assertThat(after.getState()).isEqualTo(SagaStatus.COMPENSATED);
        assertThat(after.getCurrentStep()).isEqualTo(SagaStep.SEND_NOTIFICATION); // шаг не продвинулся
    }

    @Test
    void timeoutAtCabinetStepCompensatesInReverseOrder() {
        Instant past = Instant.now().minusSeconds(300);
        SagaInstance saga = persistSaga(SagaStatus.NOTIFICATION_SENT, SagaStep.CREATE_CABINET, past);

        timeoutMonitor.scanOverdueSagas();
        outboxPublisher.publishPendingEvents();

        assertThat(sagaInstanceRepository.findById(saga.getId()).orElseThrow().getState())
                .isEqualTo(SagaStatus.COMPENSATED);

        assertThat(awaitCompensationMessage("saga.notification.compensate", saga.getCorrelationId()))
                .contains("CANCEL_NOTIFICATION");
        assertThat(awaitCompensationMessage("saga.user.compensate", saga.getCorrelationId()))
                .contains("DELETE_USER");
    }

    @Test
    void successfulAdvancePreventsLateTimeoutClaim() {
        Instant past = Instant.now().minusSeconds(300);
        SagaInstance saga = persistSaga(SagaStatus.USER_CREATED, SagaStep.SEND_NOTIFICATION, past);

        // Успешный ответ выигрывает первым: продвигаем шаг и сбрасываем дедлайн в будущее.
        int advanced = sagaInstanceRepository.advanceOnSuccess(
                saga.getId(), SagaStep.SEND_NOTIFICATION,
                SagaStatus.NOTIFICATION_SENT, SagaStep.CREATE_CABINET,
                Instant.now().plusSeconds(300), SagaStatus.awaitingResponseStatuses());
        assertThat(advanced).isEqualTo(1);

        // Поздний timeout-захват уже не проходит.
        int claimed = sagaInstanceRepository.claimForTimeoutCompensation(
                saga.getId(), Instant.now(), "late",
                SagaStatus.COMPENSATING, SagaStatus.awaitingResponseStatuses());
        assertThat(claimed).isZero();
        assertThat(sagaInstanceRepository.findById(saga.getId()).orElseThrow().getState())
                .isEqualTo(SagaStatus.NOTIFICATION_SENT);
    }

    @Test
    void doubleClaimForTimeoutSucceedsOnlyOnce() {
        Instant past = Instant.now().minusSeconds(300);
        SagaInstance saga = persistSaga(SagaStatus.USER_CREATED, SagaStep.SEND_NOTIFICATION, past);
        Instant now = Instant.now();

        int first = sagaInstanceRepository.claimForTimeoutCompensation(
                saga.getId(), now, "timeout", SagaStatus.COMPENSATING, SagaStatus.awaitingResponseStatuses());
        int second = sagaInstanceRepository.claimForTimeoutCompensation(
                saga.getId(), now, "timeout", SagaStatus.COMPENSATING, SagaStatus.awaitingResponseStatuses());

        assertThat(first).isEqualTo(1);
        assertThat(second).isZero();
    }

    private String awaitCompensationMessage(String topic, String correlationId) {
        Map<String, Object> props = KafkaTestUtils.consumerProps(
                "probe-" + UUID.randomUUID(), "true", embeddedKafka);
        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(
                props, new StringDeserializer(), new StringDeserializer()).createConsumer()) {

            embeddedKafka.consumeFromAnEmbeddedTopic(consumer, topic);
            long deadline = System.currentTimeMillis() + 20_000;
            while (System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> record : records) {
                    if (record.value() != null && record.value().contains(correlationId)) {
                        return record.value();
                    }
                }
            }
        }
        return null;
    }
}
