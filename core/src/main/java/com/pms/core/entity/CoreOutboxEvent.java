package com.pms.core.entity;

import java.time.Instant;
import java.util.UUID;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.Data;
import lombok.NoArgsConstructor;

@Entity
@Table(name = "core_outbox_events")
@Data
@NoArgsConstructor
public class CoreOutboxEvent {
    @Id
    private String eventId = UUID.randomUUID().toString();
    private String portfolioId;
    private String eventType = "PORTFOLIO_UPDATED";
    @Column(columnDefinition = "text")
    private String statePayload;
    private Instant createdAt = Instant.now();
    private Instant processedAt;
}
