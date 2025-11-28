package com.pms.ingest.entity;

import java.time.Instant;
import java.util.UUID;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Lob;
import jakarta.persistence.Table;
import lombok.Data;
import lombok.NoArgsConstructor;

@Entity
@Table(name = "outbox_events")
@Data
@NoArgsConstructor
public class OutboxEvent {
    @Id
    private String eventId = UUID.randomUUID().toString();
    private String aggregateId; // portfolioId used as key
    private String eventType;
    @Lob
    private byte[] payloadBytes;
    private Instant createdAt = Instant.now();
    private Instant processedAt;
}
