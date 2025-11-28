package com.pms.core.poller;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import com.pms.core.entity.CoreOutboxEvent;
import com.pms.core.repo.CoreOutboxRepository;

@Component
public class CoreOutboxPoller {
    private final CoreOutboxRepository coreOutboxRepo;
    private final KafkaTemplate<String, byte[]> kafkaTemplate;

    @Value("${app.outbox.batch-size:50}")
    private int batchSize;

    public CoreOutboxPoller(CoreOutboxRepository coreOutboxRepo, KafkaTemplate<String, byte[]> kafkaTemplate) {
        this.coreOutboxRepo = coreOutboxRepo;
        this.kafkaTemplate = kafkaTemplate;
    }

    @Scheduled(fixedDelayString = "${app.outbox.poll-interval-ms:200}")
    @Transactional
    public void poll() {
        Pageable pageable = PageRequest.of(0, batchSize);
        List<CoreOutboxEvent> evs = coreOutboxRepo.findUnprocessedEvents(pageable);

        if (evs.isEmpty())
            return;

        for (CoreOutboxEvent ev : evs) {
            try {
                // Key = portfolioId → ensures downstream ordering for this portfolio's state
                // updates
                kafkaTemplate
                        .send("pms-events", ev.getPortfolioId(), ev.getStatePayload().getBytes(StandardCharsets.UTF_8))
                        .get();

                // Transactional update: Mark as processed
                ev.setProcessedAt(Instant.now());
                coreOutboxRepo.save(ev);
            } catch (Exception ex) {
                System.err
                        .println("Core Outbox send failure for event: " + ev.getEventId() + ". Will retry next cycle.");
                ex.printStackTrace();
                break; // Stop batch processing on failure
            }
        }
    }
}
