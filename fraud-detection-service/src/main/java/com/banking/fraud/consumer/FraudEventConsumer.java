package com.banking.fraud.consumer;

import com.banking.fraud.service.FraudDetectionService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
@Slf4j
@RequiredArgsConstructor
public class FraudEventConsumer {

    private final FraudDetectionService fraudDetectionService;

    /** Every initiated transaction goes through a fraud check before it can complete. */
    @KafkaListener(topics = "transaction.initiated")
    public void consumeTransactionInitiated(@Payload Map<String, Object> payload) {
        log.info("Received transaction for fraud check: {}", payload.get("transactionId"));
        try {
            fraudDetectionService.checkTransaction(payload);
        } catch (Exception e) {
            log.error("Error during fraud check: {}", e.getMessage(), e);
        }
    }
}
