package com.pms.ingest.service;

import java.time.Instant;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pms.ingest.dto.TradeDto;
import com.pms.ingest.entity.OutboxEvent;
import com.pms.ingest.entity.TradeAudit;
import com.pms.ingest.repo.OutboxRepository;
import com.pms.ingest.repo.TradeAuditRepository;

@Service
public class IngestionService {
    private final TradeAuditRepository auditRepo;
    private final OutboxRepository outboxRepo;
    private final ObjectMapper mapper = new ObjectMapper();

    public IngestionService(TradeAuditRepository auditRepo, OutboxRepository outboxRepo) {
        this.auditRepo = auditRepo;
        this.outboxRepo = outboxRepo;
    }

    @Transactional
    public void ingest(TradeDto dto) {
        // Simple idempotency check
        if (auditRepo.existsByXRef(dto.getXRef()))
            return;

        TradeAudit audit = new TradeAudit();
        audit.setXRef(dto.getXRef());
        audit.setPortfolioId(dto.getPortfolioId());
        audit.setSymbol(dto.getSymbol());
        audit.setSide(dto.getSide());
        audit.setQty(dto.getQty());
        audit.setPrice(dto.getPrice());

        try {
            audit.setRawPayload(mapper.writeValueAsString(dto));
        } catch (Exception e) {
            audit.setRawPayload("Serialization Error: " + dto.toString());
        }

        audit.setIngestTimestamp(Instant.now());
        audit.setStatus("RECEIVED");
        auditRepo.save(audit);

        // create outbox event (payload as JSON bytes)
        try {
            OutboxEvent ev = new OutboxEvent();
            ev.setAggregateId(dto.getPortfolioId());
            ev.setEventType("RAW_TRADE_RECEIVED");
            ev.setPayloadBytes(mapper.writeValueAsBytes(dto));
            ev.setCreatedAt(Instant.now());
            outboxRepo.save(ev);
        } catch (Exception e) {
            throw new RuntimeException("Failed to create outbox event", e);
        }
    }
}
