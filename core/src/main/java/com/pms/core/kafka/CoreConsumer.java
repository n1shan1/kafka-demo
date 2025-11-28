package com.pms.core.kafka;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import com.pms.core.service.CoreProcessingService;

@Component
public class CoreConsumer {
    private final CoreProcessingService processingService;

    public CoreConsumer(CoreProcessingService processingService) {
        this.processingService = processingService;
    }

    // Listen to enriched-trades. The group-id is defined in application.yml
    @KafkaListener(topics = "enriched-trades", groupId = "${spring.kafka.consumer.group-id}")
    public void listen(ConsumerRecord<String, byte[]> record, Acknowledgment ack) {
        String portfolioId = record.key();
        byte[] payload = record.value();
        try {
            // Processing logic happens inside a @Transactional method in the service
            processingService.processTradeMessage(portfolioId, payload);

            // ACKNOWLEDGEMENT must happen AFTER the transaction is committed
            ack.acknowledge();
        } catch (Exception ex) {
            // Log the error. Since auto-commit is false, not acknowledging means
            // the message will be retried upon restart or re-assigned to another consumer.
            System.err.println("Error processing record for portfolio: " + portfolioId + ". Will be retried.");
            ex.printStackTrace();
            // DO NOT acknowledge on error
        }
    }
}
