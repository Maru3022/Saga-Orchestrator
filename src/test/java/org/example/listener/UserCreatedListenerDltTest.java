package org.example.listener;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.ActiveProfiles;

import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Регрессионный тест к P1 (баг №3): poison-сообщение не должно «проглатываться».
 * Листенер обязан пробросить исключение, чтобы DefaultErrorHandler выполнил
 * retry (backoff x3) и отправил запись в DLT, а offset закоммитился
 * (setCommitRecovered). Иначе партиция стопорится и poison переотправляется вечно.
 */
@SpringBootTest
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 1, topics = {"user.created", "user.created.DLT"})
class UserCreatedListenerDltTest {

    @Autowired
    private KafkaTemplate<String, String> sagaKafkaTemplate;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

    @Test
    void poisonMessageIsRoutedToDlt() {
        sagaKafkaTemplate.send("user.created", "not-json-poison");

        Map<String, Object> props = KafkaTestUtils.consumerProps("dlt-probe", "true", embeddedKafka);
        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(
                props, new StringDeserializer(), new StringDeserializer()).createConsumer()) {

            embeddedKafka.consumeFromAnEmbeddedTopic(consumer, "user.created.DLT");
            ConsumerRecord<String, String> record =
                    KafkaTestUtils.getSingleRecord(consumer, "user.created.DLT", Duration.ofSeconds(40));

            assertThat(record.value()).isEqualTo("not-json-poison");
        }
    }
}
