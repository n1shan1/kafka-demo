package com.pms.core.service;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pms.core.entity.CoreOutboxEvent;
import com.pms.core.entity.Lot;
import com.pms.core.entity.Portfolio;
import com.pms.core.entity.Position;
import com.pms.core.entity.PositionId;
import com.pms.core.entity.TransactionEntity;
import com.pms.core.repo.CoreOutboxRepository;
import com.pms.core.repo.LotRepository;
import com.pms.core.repo.PortfolioRepository;
import com.pms.core.repo.PositionRepository;
import com.pms.core.repo.TransactionRepository;

@Service
public class CoreProcessingService {
    private final TransactionRepository txnRepo;
    private final LotRepository lotRepo;
    private final PositionRepository posRepo;
    private final PortfolioRepository portfolioRepo;
    private final CoreOutboxRepository coreOutboxRepo;
    private final ObjectMapper mapper = new ObjectMapper();

    public CoreProcessingService(TransactionRepository txnRepo, LotRepository lotRepo,
            PositionRepository posRepo, PortfolioRepository portfolioRepo,
            CoreOutboxRepository coreOutboxRepo) {
        this.txnRepo = txnRepo;
        this.lotRepo = lotRepo;
        this.posRepo = posRepo;
        this.portfolioRepo = portfolioRepo;
        this.coreOutboxRepo = coreOutboxRepo;
    }

    @Transactional
    public void processTradeMessage(String portfolioId, byte[] payload) throws Exception {
        // Deserialize DTO (assuming it's a map for simplicity)
        @SuppressWarnings("unchecked")
        Map<String, Object> dto = mapper.readValue(payload, Map.class);
        String xRef = (String) dto.get("xRef");
        String symbol = (String) dto.get("symbol");
        String side = (String) dto.get("side");
        Long qty = ((Number) dto.get("qty")).longValue();
        Double price = ((Number) dto.get("price")).doubleValue();

        // 1. Idempotency Check
        if (txnRepo.existsByXRef(xRef))
            return;

        // 2. Core Processing Logic (Simplified FIFO)
        String snapshotId = "SNAP-" + Instant.now().toEpochMilli();
        double realizedPnlForThisTxn = 0.0;

        // Fetch Portfolio entity
        Portfolio p = portfolioRepo.findById(portfolioId).orElseGet(() -> {
            Portfolio np = new Portfolio();
            np.setPortfolioId(portfolioId);
            np.setCashBalance(0.0);
            np.setRealizedPnl(0.0);
            np.setMarketValueTotal(0.0);
            np.setUnrealizedPnl(0.0);
            np.setNav(0.0);
            return np;
        });

        if ("BUY".equalsIgnoreCase(side)) {
            // Create Lot
            Lot lot = new Lot();
            lot.setPortfolioId(portfolioId);
            lot.setSymbol(symbol);
            lot.setOriginalQty(qty);
            lot.setQtyRemaining(qty);
            lot.setCostPrice(price);
            lot.setPurchaseTime(Instant.now());
            lotRepo.save(lot);

            // Update Position
            Position pos = posRepo.findById(new PositionId(portfolioId, symbol)).orElse(new Position());
            if (pos.getPortfolioId() == null) {
                pos.setPortfolioId(portfolioId);
                pos.setSymbol(symbol);
                pos.setTotalQty(0L);
                pos.setAvgCost(0.0);
            }
            long newQty = pos.getTotalQty() + qty;
            double newAvg = ((pos.getAvgCost() * pos.getTotalQty()) + (price * qty)) / newQty;
            pos.setTotalQty(newQty);
            pos.setAvgCost(newAvg);
            pos.setUpdatedAt(Instant.now());
            posRepo.save(pos);

            p.setCashBalance(p.getCashBalance() - qty * price);
        } else if ("SELL".equalsIgnoreCase(side)) {
            long remaining = qty;
            // FIFO Lot Matching: only look for lots with remaining quantity
            List<Lot> lots = lotRepo.findByPortfolioIdAndSymbolAndQtyRemainingGreaterThanOrderByPurchaseTimeAsc(
                    portfolioId, symbol, 0L);

            for (Lot lot : lots) {
                if (remaining <= 0)
                    break;

                long matched = Math.min(remaining, lot.getQtyRemaining());
                realizedPnlForThisTxn += matched * (price - lot.getCostPrice());
                lot.setQtyRemaining(lot.getQtyRemaining() - matched);

                if (lot.getQtyRemaining() == 0L) {
                    lot.setClosed(true);
                }
                lotRepo.save(lot);
                remaining -= matched;
            }
            // Update Position
            Position pos = posRepo.findById(new PositionId(portfolioId, symbol))
                    .orElseThrow(() -> new RuntimeException("Sell without position"));
            pos.setTotalQty(pos.getTotalQty() - qty);
            posRepo.save(pos);

            p.setCashBalance(p.getCashBalance() + qty * price);
            p.setRealizedPnl((p.getRealizedPnl() == null ? 0.0 : p.getRealizedPnl()) + realizedPnlForThisTxn);
        }

        // 3. Save Transaction Log
        TransactionEntity txn = new TransactionEntity();
        txn.setXRef(xRef);
        txn.setPortfolioId(portfolioId);
        txn.setSymbol(symbol);
        txn.setSide(side);
        txn.setQty(qty);
        txn.setPrice(price);
        txn.setGrossValue(qty * price);
        txn.setSnapshotId(snapshotId);
        txn.setTxnTimestamp(Instant.now());
        txn.setRealizedPnl(realizedPnlForThisTxn);
        txnRepo.save(txn);

        // 4. Update Portfolio (must be done after cash/pnl calculation)
        p.setUpdateTimestamp(Instant.now());
        portfolioRepo.save(p);

        // 5. Create Core Outbox Event (State Change Notification)
        CoreOutboxEvent oe = new CoreOutboxEvent();
        oe.setPortfolioId(portfolioId);
        // Create a summary state payload
        String statePayload = mapper.writeValueAsString(Map.of(
                "portfolioId", portfolioId,
                "realizedPnl", p.getRealizedPnl(),
                "cashBalance", p.getCashBalance(),
                "lastTxnRef", xRef,
                "snapshotId", snapshotId,
                "timestamp", Instant.now().toString()));
        oe.setStatePayload(statePayload);
        coreOutboxRepo.save(oe);
    }
}
