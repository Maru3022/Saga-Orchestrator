package org.example.metrics;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

import java.util.function.Supplier;

/**
 * Структурированные метрики надёжности саги (Micrometer).
 * Регистрирует счётчики timeout/компенсаций и gauge «саги в ожидании ответа».
 */
@Component
public class SagaMetrics {

    private final MeterRegistry registry;

    public SagaMetrics(MeterRegistry registry) {
        this.registry = registry;
    }

    public void timeoutTriggered() {
        registry.counter("saga.timeout.triggered").increment();
    }

    public void timeoutSkipped() {
        registry.counter("saga.timeout.skipped").increment();
    }

    public void compensationStarted() {
        registry.counter("saga.compensation.started").increment();
    }

    public void compensationCompleted() {
        registry.counter("saga.compensation.completed").increment();
    }

    public void compensationFailed() {
        registry.counter("saga.compensation.failed").increment();
    }

    /** Ответ пришёл слишком поздно: сага уже перехвачена timeout-монитором (гонка проиграна). */
    public void responseRaceSkipped() {
        registry.counter("saga.response.race.skipped").increment();
    }

    public void registerInProgressGauge(Supplier<Number> valueSupplier) {
        Gauge.builder("saga.in.progress", valueSupplier)
                .description("Саги в ожидании ответа от сервиса (активный дедлайн)")
                .register(registry);
    }
}
