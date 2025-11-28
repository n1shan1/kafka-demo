package com.pms.core.entity;

import java.time.Instant;
import java.util.UUID;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.Data;
import lombok.NoArgsConstructor;

@Entity
@Table(name = "lots")
@Data
@NoArgsConstructor
public class Lot {
    @Id
    private String lotId = UUID.randomUUID().toString();
    private String portfolioId;
    private String symbol;
    private Long originalQty;
    private Long qtyRemaining;
    private Double costPrice;
    private Instant purchaseTime;
    private Boolean closed = false;
    private String closingTxnId;
}
