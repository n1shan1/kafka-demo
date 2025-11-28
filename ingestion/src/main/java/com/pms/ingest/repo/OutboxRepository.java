package com.pms.ingest.repo;

import java.util.List;

import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

import com.pms.ingest.entity.OutboxEvent;

public interface OutboxRepository extends JpaRepository<OutboxEvent, String> {
    @Query("SELECT o FROM OutboxEvent o WHERE o.processedAt IS NULL ORDER BY o.createdAt ASC")
    List<OutboxEvent> findUnprocessedEvents(Pageable pageable);
}
