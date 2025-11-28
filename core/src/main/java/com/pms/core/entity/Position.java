package com.pms.core.entity;

import java.time.Instant;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.IdClass;
import jakarta.persistence.Table;
import lombok.Data;
import lombok.NoArgsConstructor;

@Entity
@Table(name = "positions")
@IdClass(PositionId.class)
@Data
@NoArgsConstructor
public class Position {
    @Id
    private String portfolioId;
    @Id
    private String symbol;
    private Long totalQty;
    private Double avgCost;
    private Double marketPrice;
    private Double marketValue;
    private Double unrealizedPnl;
    private Instant updatedAt;
}
