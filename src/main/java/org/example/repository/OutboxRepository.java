package org.example.repository;

import org.example.model.OutboxEvent;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Repository
public interface OutboxRepository extends JpaRepository<OutboxEvent, UUID> {

    List<OutboxEvent> findByStatus(OutboxEvent.OutboxStatus status, Pageable pageable);

    @Transactional
    @Modifying
    @Query("UPDATE OutboxEvent e SET e.status = 'PUBLISHED', e.publishedAt = :publishedAt " +
           "WHERE e.id = :id AND e.status = 'PENDING'")
    int markAsPublished(@Param("id") UUID id, @Param("publishedAt") Instant publishedAt);

    @Transactional
    @Modifying
    @Query("UPDATE OutboxEvent e SET e.retryCount = e.retryCount + 1, e.lastError = :error, " +
           "e.status = CASE WHEN e.retryCount + 1 >= e.maxRetries THEN 'FAILED' ELSE 'PENDING' END " +
           "WHERE e.id = :id AND e.status = 'PENDING'")
    int markAsFailed(@Param("id") UUID id, @Param("error") String error);
    
    @Transactional
    @Modifying
    @Query("DELETE FROM OutboxEvent e WHERE e.status = 'PUBLISHED' AND e.publishedAt < :before")
    void deleteOldPublishedEvents(@Param("before") Instant before);
}
