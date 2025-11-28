package com.pms.core.repo;

import org.springframework.data.jpa.repository.JpaRepository;

import com.pms.core.entity.Position;
import com.pms.core.entity.PositionId;

public interface PositionRepository extends JpaRepository<Position, PositionId> {
}
