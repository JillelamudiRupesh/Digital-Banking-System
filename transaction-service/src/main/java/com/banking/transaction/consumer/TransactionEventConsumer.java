package com.banking.transaction.consumer;

import com.banking.transaction.service.TransactionService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.util.Map;

/** Listens to fraud-detection-service's verdicts and lets the saga orchestrator decide what to do next. */
@Component
@Slf4j
@RequiredArgsConstructor
public class TransactionEventConsumer {

    private final TransactionService transactionService;

    /** Nothing suspicious -> complete the transaction (credit the receiver). */
    @KafkaListener(topics = "fraud.check.clean")
    public void consumeFraudCheckClean(@Payload Map<String, Object> payload) {
        try {
            transactionService.processCleanResult((String) payload.get("transactionId"));
        } catch (Exception e) {
            log.error("Error processing fraud check result: {}", e.getMessage(), e);
        }
    }

    /** Suspicious -> generate OTP and ask the user to verify. */
    @KafkaListener(topics = "verification.required")
    public void consumeVerificationRequired(@Payload Map<String, Object> payload) {
        try {
            transactionService.handleVerificationRequired(payload);
        } catch (Exception e) {
            log.error("Error handling verification.required: {}", e.getMessage(), e);
        }
    }
}
