package com.pms.core.repo;

import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;

import com.pms.core.entity.Lot;

public interface LotRepository extends JpaRepository<Lot, String> {
    List<Lot> findByPortfolioIdAndSymbolAndQtyRemainingGreaterThanOrderByPurchaseTimeAsc(
            String portfolioId, String symbol, Long qtyRemaining);
}
