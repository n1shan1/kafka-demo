package com.pms.ingest.entity;

import jakarta.persistence.*;
import java.time.Instant;
import java.util.UUID;
import lombok.Data;
import lombok.NoArgsConstructor;

@Entity
@Table(name = "trade_audit_log")
@Data
@NoArgsConstructor
public class TradeAudit {
    @Id
    private String id = UUID.randomUUID().toString();
    private String xRef;
    private String portfolioId;
    private String symbol;
    private String side;
    private Long qty;
    private Double price;
    @Column(columnDefinition = "text")
    private String rawPayload;
    private Instant ingestTimestamp;
    private String status; // RECEIVED/VALID/INVALID/PROCESSED
    private String errorMessage;
}
