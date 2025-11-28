package com.pms.core.repo;

import java.util.List;

import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

import com.pms.core.entity.CoreOutboxEvent;

public interface CoreOutboxRepository extends JpaRepository<CoreOutboxEvent, String> {
    @Query("SELECT o FROM CoreOutboxEvent o WHERE o.processedAt IS NULL ORDER BY o.createdAt ASC")
    List<CoreOutboxEvent> findUnprocessedEvents(Pageable pageable);
}
