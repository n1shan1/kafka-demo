package com.pms.ingest.repo;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import com.pms.ingest.entity.TradeAudit;

public interface TradeAuditRepository extends JpaRepository<TradeAudit, String> {
    @Query("SELECT CASE WHEN COUNT(t) > 0 THEN true ELSE false END FROM TradeAudit t WHERE t.xRef = :xRef")
    boolean existsByXRef(@Param("xRef") String xRef);
}
