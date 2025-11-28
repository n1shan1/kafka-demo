package com.pms.core.repo;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import com.pms.core.entity.TransactionEntity;

public interface TransactionRepository extends JpaRepository<TransactionEntity, String> {
    @Query("SELECT CASE WHEN COUNT(t) > 0 THEN true ELSE false END FROM TransactionEntity t WHERE t.xRef = :xRef")
    boolean existsByXRef(@Param("xRef") String xRef);
}
