package integration;

import org.example.SagaOrchestratorApplication;
import org.example.model.SagaInstance;
import org.example.model.OutboxEvent;
import org.example.repository.OutboxEventRepository;
import org.example.model.SagaStatus;
import org.example.repository.SagaInstanceRepository;
import org.example.service.SagaTimeoutMonitor;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Runs the real Flyway migrations (no Hibernate DDL) on PostgreSQL, upgrading a pre-V3 database. */
@SpringBootTest(classes = SagaOrchestratorApplication.class, properties = {
        "saga.timeout-check-initial-delay-ms=3600000",
        "saga.timeout-check-interval-ms=3600000",
        "spring.flyway.enabled=true",
        "spring.jpa.hibernate.ddl-auto=none",
        "spring.jpa.properties.hibernate.dialect=org.hibernate.dialect.PostgreSQLDialect",
        "spring.datasource.driver-class-name=org.postgresql.Driver"
})
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 1, topics = {
        "saga.notification.compensate", "saga.cabinet.compensate", "saga.user.compensate"
})
@Testcontainers(disabledWithoutDocker = true)
class PostgresMigrationIT {

    private static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    @DynamicPropertySource
    static void datasource(DynamicPropertyRegistry registry) throws Exception {
        if (!POSTGRES.isRunning()) {
            POSTGRES.start();
            seedPreV3Database();
        }
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }

    private static void seedPreV3Database() throws Exception {
        Flyway.configure().dataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())
                .target("2").load().migrate();
        try (Connection c = DriverManager.getConnection(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
             Statement st = c.createStatement()) {
            st.executeUpdate("""
                    INSERT INTO saga_instances (id, correlation_id, user_id, user_email, status, current_step, created_at, updated_at)
                    VALUES (gen_random_uuid(), 'legacy-active', 'u1', 'a@b.c', 'NOTIFICATION_SENT', 'CREATE_CABINET',
                            now(), now() - interval '10 minutes'),
                           (gen_random_uuid(), 'legacy-done', 'u2', 'a@b.c', 'COMPLETED', 'CALCULATE_NUTRITION', now(), now())
                    """);
            st.executeUpdate("""
                    INSERT INTO outbox_events (correlation_id, saga_id, event_type, payload, topic, status)
                    SELECT correlation_id, id, 'LEGACY_EVENT', 'legacy-outbox-payload', 'legacy.topic', 'PENDING'
                    FROM saga_instances
                    WHERE correlation_id = 'legacy-active'
                    """);
        }
    }

    @Autowired
    private SagaInstanceRepository repository;
    @Autowired
    private SagaTimeoutMonitor monitor;
    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private OutboxEventRepository outboxRepository;

    @Test
    void v3V4AndV5UpgradeLegacyRowsAndTimeoutCompensatesInFlightSaga() {
        assertThat(jdbc.queryForObject("select max(version) from flyway_schema_history", String.class)).isEqualTo("5");

        OutboxEvent legacyOutbox = outboxRepository.findByCorrelationId("legacy-active").orElseThrow();
        assertThat(legacyOutbox.getAggregateType()).isEqualTo("SagaInstance");
        assertThat(legacyOutbox.getAggregateId()).isEqualTo("legacy-active");
        assertThat(legacyOutbox.getStatus()).isEqualTo("PENDING");
        assertThat(jdbc.queryForObject(
                "select payload #>> '{}' from outbox_events where correlation_id = 'legacy-active'",
                String.class)).isEqualTo("legacy-outbox-payload");

        SagaInstance active = repository.findByCorrelationId("legacy-active").orElseThrow();
        SagaInstance done = repository.findByCorrelationId("legacy-done").orElseThrow();
        long doneVersionBeforeTimeout = done.getVersion();
        assertThat(active.getDeadlineAt()).isBefore(Instant.now());
        assertThat(active.getVersion()).isZero();
        assertThat(active.getCompensationAttempts()).isZero();
        assertThat(active.getUserCreatedBySaga()).isFalse();
        assertThat(done.getDeadlineAt()).isNull();

        monitor.checkDueSagaInstances();

        SagaInstance compensated = repository.findByCorrelationId("legacy-active").orElseThrow();
        assertThat(compensated.getState()).isEqualTo(SagaStatus.COMPENSATED);
        assertThat(compensated.getDeadlineAt()).isNull();
        assertThat(compensated.getVersion()).isPositive();
        assertThat(repository.findByCorrelationId("legacy-done").orElseThrow().getVersion())
                .isEqualTo(doneVersionBeforeTimeout);
    }

    @Test
    void versionColumnRejectsStaleUpdate() {
        SagaInstance first = repository.findByCorrelationId("legacy-done").orElseThrow();
        SagaInstance stale = repository.findByCorrelationId("legacy-done").orElseThrow();

        first.setErrorMessage("first");
        repository.saveAndFlush(first);
        stale.setErrorMessage("stale");

        assertThatThrownBy(() -> repository.saveAndFlush(stale))
                .isInstanceOf(ObjectOptimisticLockingFailureException.class);
    }
}
