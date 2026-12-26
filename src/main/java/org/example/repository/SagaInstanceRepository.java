package org.example.repository;

import org.example.model.SagaInstance;
import org.example.model.SagaStatus;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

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

    @Query("select s.id from SagaInstance s where s.deadlineAt <= :now and s.state not in :terminalStates order by s.deadlineAt")
    List<UUID> findDueSagaIds(@Param("now") Instant now,
                              @Param("terminalStates") Collection<SagaStatus> terminalStates,
                              Pageable pageable);
}
