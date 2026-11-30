package org.example.repository;

import org.example.model.SagaInstance;
import org.example.model.SagaStatus;
import org.example.model.SagaStep;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public interface SagaInstanceRepository extends JpaRepository<SagaInstance, UUID> {

    Optional<SagaInstance> findByCorrelationId(String correlationId);

    boolean existsByCorrelationId(String correlationId);

    List<SagaInstance> findByState(SagaStatus state);

    List<SagaInstance> findByUserId(String userId);

    /**
     * Просроченные экземпляры в ожидающих статусах — кандидаты на timeout-компенсацию.
     * Экземпляры с {@code deadline_at = NULL} (терминальные/старые) не попадают.
     */
    List<SagaInstance> findByStateInAndDeadlineAtBefore(Collection<SagaStatus> states, Instant now);

    /** Количество экземпляров в указанных статусах (для метрики in-progress). */
    long countByStateIn(Collection<SagaStatus> states);

    /**
     * Атомарный переход «шаг успешно выполнен»: продвигаем статус/шаг, ставим новый дедлайн и
     * инкрементируем version. Возвращает число изменённых строк: 1 — переход выигран,
     * 0 — переход уже выполнен/перехвачен другим потоком (timeout, дубль ответа).
     */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE SagaInstance s SET s.state = :newState, s.currentStep = :newStep, "
            + "s.deadlineAt = :deadline, s.version = s.version + 1 "
            + "WHERE s.id = :id AND s.currentStep = :expectedStep AND s.state IN :activeStates")
    int advanceOnSuccess(@Param("id") UUID id,
                         @Param("expectedStep") SagaStep expectedStep,
                         @Param("newState") SagaStatus newState,
                         @Param("newStep") SagaStep newStep,
                         @Param("deadline") Instant deadline,
                         @Param("activeStates") Collection<SagaStatus> activeStates);

    /**
     * Атомарная фиксация провала шага (перед retry/компенсацией): статус → *_FAILED, дедлайн сброшен.
     * 0 строк — ответ уже обработан/перехвачен.
     */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE SagaInstance s SET s.state = :failedState, s.deadlineAt = null, s.version = s.version + 1 "
            + "WHERE s.id = :id AND s.currentStep = :expectedStep AND s.state IN :activeStates")
    int markStepFailed(@Param("id") UUID id,
                       @Param("expectedStep") SagaStep expectedStep,
                       @Param("failedState") SagaStatus failedState,
                       @Param("activeStates") Collection<SagaStatus> activeStates);

    /**
     * Атомарный retry: статус → ожидающий, новый дедлайн, retryCount++.
     * Не выполняется из терминальных/COMPENSATING статусов.
     */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE SagaInstance s SET s.state = :newState, s.deadlineAt = :deadline, "
            + "s.retryCount = :retryCount, s.errorMessage = :errorMessage, s.version = s.version + 1 "
            + "WHERE s.id = :id AND s.currentStep = :expectedStep AND s.state NOT IN :blockedStates")
    int markRetry(@Param("id") UUID id,
                  @Param("expectedStep") SagaStep expectedStep,
                  @Param("newState") SagaStatus newState,
                  @Param("deadline") Instant deadline,
                  @Param("retryCount") int retryCount,
                  @Param("errorMessage") String errorMessage,
                  @Param("blockedStates") Collection<SagaStatus> blockedStates);

    /**
     * Атомарный захват просроченной саги для компенсации (timeout).
     * Захватывает только ожидающие статусы с истёкшим дедлайном; повторный захват вернёт 0,
     * терминальный (успешно завершённый) экземпляр захвачен не будет.
     */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE SagaInstance s SET s.state = :compensatingState, s.errorMessage = :reason, "
            + "s.deadlineAt = null, s.version = s.version + 1 "
            + "WHERE s.id = :id AND s.state IN :activeStates "
            + "AND s.deadlineAt IS NOT NULL AND s.deadlineAt < :now")
    int claimForTimeoutCompensation(@Param("id") UUID id,
                                    @Param("now") Instant now,
                                    @Param("reason") String reason,
                                    @Param("compensatingState") SagaStatus compensatingState,
                                    @Param("activeStates") Collection<SagaStatus> activeStates);

    /**
     * Атомарный перевод в COMPENSATING (путь retry-exhausted). Терминальные статусы и уже
     * начатая компенсация повторно не запускаются.
     */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE SagaInstance s SET s.state = :compensatingState, s.errorMessage = :reason, "
            + "s.deadlineAt = null, s.version = s.version + 1 "
            + "WHERE s.id = :id AND s.state NOT IN :blockedStates")
    int markCompensating(@Param("id") UUID id,
                         @Param("reason") String reason,
                         @Param("compensatingState") SagaStatus compensatingState,
                         @Param("blockedStates") Collection<SagaStatus> blockedStates);

    /** Атомарное завершение успешной саги: статус → COMPLETED, дедлайн сброшен. */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE SagaInstance s SET s.state = :completedState, s.completedAt = :completedAt, "
            + "s.deadlineAt = null, s.version = s.version + 1 "
            + "WHERE s.id = :id AND s.currentStep = :expectedStep AND s.state IN :activeStates")
    int markCompleted(@Param("id") UUID id,
                      @Param("expectedStep") SagaStep expectedStep,
                      @Param("completedState") SagaStatus completedState,
                      @Param("completedAt") Instant completedAt,
                      @Param("activeStates") Collection<SagaStatus> activeStates);

    /** Атомарное завершение компенсации: COMPENSATING → COMPENSATED. */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE SagaInstance s SET s.state = :compensatedState, s.completedAt = :completedAt, "
            + "s.deadlineAt = null, s.version = s.version + 1 "
            + "WHERE s.id = :id AND s.state = :compensatingState")
    int markCompensated(@Param("id") UUID id,
                        @Param("compensatedState") SagaStatus compensatedState,
                        @Param("compensatingState") SagaStatus compensatingState,
                        @Param("completedAt") Instant completedAt);

    /** Атомарная фиксация провала компенсации: COMPENSATING → FAILED (terminal). */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE SagaInstance s SET s.state = :failedState, s.errorMessage = :reason, "
            + "s.deadlineAt = null, s.version = s.version + 1 "
            + "WHERE s.id = :id AND s.state = :compensatingState")
    int markCompensationFailed(@Param("id") UUID id,
                               @Param("reason") String reason,
                               @Param("failedState") SagaStatus failedState,
                               @Param("compensatingState") SagaStatus compensatingState);
}
