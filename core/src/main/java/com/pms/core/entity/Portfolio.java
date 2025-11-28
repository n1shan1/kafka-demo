package com.pms.core.entity;

import java.time.Instant;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.Data;
import lombok.NoArgsConstructor;

@Entity
@Table(name = "portfolios")
@Data
@NoArgsConstructor
public class Portfolio {
    @Id
    private String portfolioId;
    private Double cashBalance;
    private Double realizedPnl;
    private Double unrealizedPnl;
    private Double marketValueTotal;
    private Double nav;
    private Instant updateTimestamp;
    private Long version = 1L;
}
