package org.example.integration;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.example.model.OutboxEvent;
import org.example.model.SagaInstance;
import org.example.model.SagaState;
import org.example.repository.OutboxEventRepository;
import org.example.repository.SagaInstanceRepository;
import org.example.service.TransactionalOutboxSagaService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

@DataJpaTest(properties = {
        "spring.jpa.hibernate.ddl-auto=none",
        "spring.flyway.enabled=true",
        "spring.jpa.properties.hibernate.dialect=org.hibernate.dialect.PostgreSQLDialect"
})
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Import({
        TransactionalOutboxSagaService.class,
        org.example.service.SagaOutboxService.class,
        OutboxTransactionIT.JacksonConfiguration.class
})
@Testcontainers
class OutboxTransactionIT {

    @Container
    static final PostgreSQLContainer<?> postgres =
            new PostgreSQLContainer<>("postgres:16-alpine")
                    .withDatabaseName("saga_orchestrator")
                    .withUsername("fitflow")
                    .withPassword("fitflow-test-placeholder");

    @org.springframework.test.context.DynamicPropertySource
    static void databaseProperties(org.springframework.test.context.DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.datasource.driver-class-name", () -> "org.postgresql.Driver");
        registry.add("spring.flyway.enabled", () -> "true");
    }

    @Autowired
    private TransactionalOutboxSagaService sagaService;

    @Autowired
    private OutboxEventRepository outboxRepository;

    @Autowired
    private SagaInstanceRepository sagaInstanceRepository;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Test
    @org.springframework.transaction.annotation.Transactional(
            propagation = org.springframework.transaction.annotation.Propagation.NOT_SUPPORTED)
    void commitsSagaInstanceAndOutboxEventInTheSameTransaction() {
        TransactionTemplate transaction = new TransactionTemplate(transactionManager);
        SagaState state = transaction.execute(status -> sagaService.startSagaWithOutbox(
                "CREATE_PROGRAM",
                Map.of("email", "owner@example.invalid", "goal", "strength"),
                "owner-1"));

        assertNotNull(state);
        SagaInstance instance = sagaInstanceRepository.findByCorrelationId(state.getSagaId()).orElseThrow();
        OutboxEvent event = outboxRepository.findByCorrelationId(state.getSagaId()).orElseThrow();

        assertEquals("owner-1", instance.getUserId());
        assertEquals("SagaInstance", event.getAggregateType());
        assertEquals(state.getSagaId(), event.getAggregateId());
        assertEquals("CREATE_PROGRAM_REQUESTED", event.getEventType());
        assertEquals("PENDING", event.getStatus());
        assertEquals("object", jdbcTemplate.queryForObject(
                "select jsonb_typeof(payload) from outbox_events where id = ?",
                String.class,
                event.getId()));
    }

    @Test
    @org.springframework.transaction.annotation.Transactional(
            propagation = org.springframework.transaction.annotation.Propagation.NOT_SUPPORTED)
    void rollsBackSagaInstanceAndOutboxRowTogether() {
        TransactionTemplate transaction = new TransactionTemplate(transactionManager);
        long outboxBefore = outboxRepository.count();

        assertThrows(IllegalStateException.class, () ->
                transaction.execute(status -> {
                    sagaService.startSagaWithOutbox(
                            "CREATE_PROGRAM",
                            Map.of("email", "owner@example.invalid"),
                            "owner-1");
                    throw new IllegalStateException("force rollback");
                }));

        assertEquals(outboxBefore, outboxRepository.count());
        assertEquals(0L, sagaInstanceRepository.count());
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class JacksonConfiguration {
        @Bean
        @Primary
        ObjectMapper sagaOutboxObjectMapper() {
            return new ObjectMapper().findAndRegisterModules();
        }
    }
}
