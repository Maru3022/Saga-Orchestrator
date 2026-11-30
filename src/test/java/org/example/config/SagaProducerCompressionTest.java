package org.example.config;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Регрессионный тест к P1: producer не должен использовать snappy-сжатие.
 * snappy тянет native-библиотеку под glibc и падает на alpine (musl libc) с
 * UnsatisfiedLinkError (ld-linux-x86-64.so.2), из-за чего сага не могла отправить
 * компенсационные сообщения. Разрешён только libc-независимый gzip.
 */
class SagaProducerCompressionTest {

    @Test
    void producerCompressionMustNotBeSnappy() {
        SagaMessagingConfig config = new SagaMessagingConfig();
        var producerFactory = config.sagaStringProducerFactory(new KafkaProperties());

        Object compression = producerFactory.getConfigurationProperties()
                .get(ProducerConfig.COMPRESSION_TYPE_CONFIG);

        assertThat(compression).isNotEqualTo("snappy");
        assertThat(compression).isEqualTo("gzip");
    }
}
