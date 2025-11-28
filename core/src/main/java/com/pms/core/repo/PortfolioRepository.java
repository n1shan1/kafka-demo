package com.pms.core.repo;

import org.springframework.data.jpa.repository.JpaRepository;

import com.pms.core.entity.Portfolio;

public interface PortfolioRepository extends JpaRepository<Portfolio, String> {
}
