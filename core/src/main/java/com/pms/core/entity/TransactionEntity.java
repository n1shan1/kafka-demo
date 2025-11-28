package com.pms.core.entity;

import java.time.Instant;
import java.util.UUID;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.Data;
import lombok.NoArgsConstructor;

@Entity
@Table(name = "transactions")
@Data
@NoArgsConstructor
public class TransactionEntity {
    @Id
    private String txnId = UUID.randomUUID().toString();
    private String xRef;
    private String portfolioId;
    private String symbol;
    private String side;
    private Long qty;
    private Double price;
    private Double grossValue;
    private String snapshotId;
    private Double realizedPnl;
    private Instant txnTimestamp;
}
