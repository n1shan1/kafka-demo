package com.pms.ingest.poller;

import java.time.Instant;
import java.util.List;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import com.pms.ingest.entity.OutboxEvent;
import com.pms.ingest.repo.OutboxRepository;

@Component
public class OutboxPoller {
    private final OutboxRepository outboxRepo;
    private final KafkaTemplate<String, byte[]> kafkaTemplate;

    public OutboxPoller(OutboxRepository outboxRepo, KafkaTemplate<String, byte[]> kafkaTemplate) {
        this.outboxRepo = outboxRepo;
        this.kafkaTemplate = kafkaTemplate;
    }

    @Value("${app.outbox.poll-interval-ms:200}")
    private long pollInterval;

    @Value("${app.outbox.batch-size:50}")
    private int batchSize;

    // Fixed delay ensures that the poller only runs after the previous execution
    // completes.
    @Scheduled(fixedDelayString = "${app.outbox.poll-interval-ms:200}")
    @Transactional
    public void pollAndPublish() {
        // Note: Using findTop50 in the repo query is better for batching
        Pageable pageable = PageRequest.of(0, batchSize);
        List<OutboxEvent> events = outboxRepo.findUnprocessedEvents(pageable);

        if (events.isEmpty())
            return;

        for (OutboxEvent ev : events) {
            try {
                // Key = aggregateId (portfolioId) → preserves ordering for the portfolio
                kafkaTemplate.send("enriched-trades", ev.getAggregateId(), ev.getPayloadBytes()).get();

                // Transactional update: Mark as processed in the same transaction context
                ev.setProcessedAt(Instant.now());
                outboxRepo.save(ev);
            } catch (Exception ex) {
                // Log and break the batch to prevent reprocessing issues until the error is
                // fixed.
                System.err.println("Kafka send failure for event: " + ev.getEventId() + ". Will retry next cycle.");
                ex.printStackTrace();
                break;
            }
        }
    }
}
