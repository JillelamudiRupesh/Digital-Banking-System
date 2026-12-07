package com.banking.transaction.service;

import com.banking.transaction.client.AccountServiceClient;
import com.banking.transaction.dto.TransactionResponse;
import com.banking.transaction.dto.TransferRequest;
import com.banking.transaction.entity.Transaction;
import com.banking.transaction.entity.TransactionStatus;
import com.banking.transaction.entity.TransactionType;
import com.banking.transaction.repository.TransactionRepository;
import feign.FeignException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.math.BigDecimal;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Saga orchestrator ("the decider").
 *
 *  1. transfer():  debit sender (Feign) -> save PROCESSING -> publish transaction.initiated
 *  2. fraud-detection-service answers with either
 *       fraud.check.clean      -> processCleanResult() -> completeTransaction()
 *       verification.required  -> handleVerificationRequired() -> OTP in Redis -> transaction.otp.generated
 *  3. verifyOtp(): correct -> complete, expired -> refund, wrong -> block account + refund
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class TransactionService {

    static final String TOPIC_INITIATED = "transaction.initiated";
    static final String TOPIC_COMPLETED = "transaction.completed";
    static final String TOPIC_REFUNDED = "transaction.refunded";
    static final String TOPIC_OTP_GENERATED = "transaction.otp.generated";
    static final String TOPIC_FRAUD_DETECTED = "fraud.detected";

    private static final long OTP_EXPIRY_MINUTES = 5;
    private static final SecureRandom RANDOM = new SecureRandom();

    private final TransactionRepository transactionRepository;
    private final AccountServiceClient accountServiceClient;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final StringRedisTemplate redisTemplate;

    // ------------------------------------------------------------------ saga step 1 + 2

    /** Initiate transfer: deduct from sender, save as PROCESSING, publish event for the fraud check. */
    public TransactionResponse transfer(TransferRequest request) {
        String sender = request.getSenderAccountNumber();
        String receiver = request.getReceiverAccountNumber();
        BigDecimal amount = request.getAmount();

        if (sender.equals(receiver)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Sender and receiver must be different");
        }
        log.info("Saga start: transfer {} from {} to {}", amount, sender, receiver);

        // Fail fast if the receiver does not exist, otherwise the later credit would fail after money left the sender.
        try {
            accountServiceClient.getBalance(receiver);
        } catch (FeignException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Receiver account not found: " + receiver);
        }

        // Saga step 1: deduct from sender
        try {
            accountServiceClient.deductBalance(sender, amount);
        } catch (FeignException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Could not debit sender: " + e.getMessage());
        }

        Transaction saved = null;
        try {
            // Save as PROCESSING (not completed, not failed, not flagged)
            Transaction tx = Transaction.builder()
                    .senderAccountNumber(sender)
                    .receiverAccountNumber(receiver)
                    .amount(amount)
                    .type(TransactionType.TRANSFER)
                    .status(TransactionStatus.PROCESSING)
                    .description(request.getDescription())
                    .referenceNumber(UUID.randomUUID().toString())
                    .build();
            saved = transactionRepository.save(tx);
            log.info("Transaction saved as PROCESSING: {}", saved.getId());

            // Saga step 2: publish for fraud check
            kafkaTemplate.send(TOPIC_INITIATED, saved.getId(), event(
                    "transactionId", saved.getId(),
                    "senderAccountNumber", sender,
                    "receiverAccountNumber", receiver,
                    "amount", amount.toPlainString(),
                    "description", request.getDescription()));
            log.info("Saga step 2: {} published for {}", TOPIC_INITIATED, saved.getId());
        } catch (Exception e) {
            // Money already left the sender but we could not continue -> give it back.
            log.error("Transfer failed after debit, refunding sender: {}", e.getMessage(), e);
            try {
                accountServiceClient.creditBalance(sender, amount);
                if (saved != null) {
                    saved.setStatus(TransactionStatus.FAILED);
                    saved.setFailureReason("Internal error, amount refunded");
                    transactionRepository.save(saved);
                }
            } catch (Exception refundError) {
                log.error("CRITICAL: refund failed for sender {} amount {}: {}", sender, amount,
                        refundError.getMessage(), refundError);
            }
            throw new ResponseStatusException(HttpStatus.INTERNAL_SERVER_ERROR, "Transfer failed, amount refunded");
        }
        return TransactionResponse.from(saved);
    }

    // ------------------------------------------------------------------ queries

    public TransactionResponse getTransaction(String transactionId) {
        return TransactionResponse.from(find(transactionId));
    }

    public List<TransactionResponse> getTransactionHistory(String accountNumber) {
        return transactionRepository
                .findBySenderAccountNumberOrReceiverAccountNumberOrderByCreatedAtDesc(accountNumber, accountNumber)
                .stream().map(TransactionResponse::from).toList();
    }

    // ------------------------------------------------------------------ fraud service answers

    /** fraud.check.clean -> credit receiver. */
    public void processCleanResult(String transactionId) {
        Transaction tx = find(transactionId);
        if (tx.getStatus() != TransactionStatus.PROCESSING) {   // idempotency guard: no double credit
            log.warn("Transaction {} not PROCESSING (is {}), skipping", transactionId, tx.getStatus());
            return;
        }
        completeTransaction(tx);
    }

    /** verification.required -> generate OTP, keep it in Redis for 5 minutes, ask notification-service to send it. */
    public void handleVerificationRequired(Map<String, Object> payload) {
        String transactionId = (String) payload.get("transactionId");
        String accountNumber = (String) payload.get("accountNumber");
        String reason = (String) payload.get("reason");
        log.info("Verification required for transaction {}: {}", transactionId, reason);

        Transaction tx = find(transactionId);
        if (tx.getStatus() != TransactionStatus.PROCESSING) {   // idempotency guard
            log.warn("Transaction {} not PROCESSING (is {}), skipping", transactionId, tx.getStatus());
            return;
        }

        String otp = String.format("%06d", 100_000 + RANDOM.nextInt(900_000));
        redisTemplate.opsForValue().set(otpKey(transactionId), otp, Duration.ofMinutes(OTP_EXPIRY_MINUTES));

        tx.setStatus(TransactionStatus.PENDING_VERIFICATION);
        transactionRepository.save(tx);
        log.info("OTP generated for transaction {} (expires in {} min)", transactionId, OTP_EXPIRY_MINUTES);

        kafkaTemplate.send(TOPIC_OTP_GENERATED, transactionId, event(
                "transactionId", transactionId,
                "accountNumber", accountNumber,
                "amount", tx.getAmount().toPlainString(),
                "reason", reason,
                "otp", otp,
                "otpExpiryMinutes", OTP_EXPIRY_MINUTES));
    }

    // ------------------------------------------------------------------ OTP verification

    public TransactionResponse verifyOtp(String transactionId, String otp) {
        log.info("OTP verification requested for transaction {}", transactionId);
        Transaction tx = find(transactionId);

        if (tx.getStatus() != TransactionStatus.PENDING_VERIFICATION) {
            throw new ResponseStatusException(HttpStatus.CONFLICT,
                    "Transaction is not awaiting verification (status: " + tx.getStatus() + ")");
        }

        String key = otpKey(transactionId);
        String storedOtp = redisTemplate.opsForValue().get(key);

        if (storedOtp == null) {                                  // Case 1: OTP expired
            log.warn("OTP expired for transaction {}", transactionId);
            compensate(tx, "OTP expired, transaction cancelled", TransactionStatus.FAILED);
        } else if (!storedOtp.equals(otp)) {                      // Case 2: wrong OTP
            log.warn("Wrong OTP for transaction {}, blocking account and refunding", transactionId);
            redisTemplate.delete(key);
            blockAccountAndCompensate(tx, "Wrong OTP entered, account blocked for security");
        } else {                                                  // Case 3: correct OTP
            log.info("OTP verified, completing transaction {}", transactionId);
            redisTemplate.delete(key);
            completeTransaction(tx);
        }
        return TransactionResponse.from(find(transactionId));
    }

    // ------------------------------------------------------------------ saga end states

    /** Credit receiver: mark COMPLETED and publish transaction.completed (account-service credits the receiver). */
    private void completeTransaction(Transaction tx) {
        tx.setStatus(TransactionStatus.COMPLETED);
        tx.setCompletedAt(LocalDateTime.now());
        transactionRepository.save(tx);

        kafkaTemplate.send(TOPIC_COMPLETED, tx.getId(), event(
                "transactionId", tx.getId(),
                "senderAccountNumber", tx.getSenderAccountNumber(),
                "receiverAccountNumber", tx.getReceiverAccountNumber(),
                "amount", tx.getAmount().toPlainString(),
                "description", tx.getDescription()));
        log.info("Saga complete: transaction {} completed", tx.getId());
    }

    /** Compensating transaction: undo step 1 by crediting the sender back. */
    private void compensate(Transaction tx, String reason, TransactionStatus finalStatus) {
        log.warn("Saga compensation: refunding {} to {}", tx.getAmount(), tx.getSenderAccountNumber());

        accountServiceClient.creditBalance(tx.getSenderAccountNumber(), tx.getAmount());

        tx.setStatus(finalStatus);
        tx.setFailureReason(reason + " - saga compensation executed, amount refunded");
        transactionRepository.save(tx);

        kafkaTemplate.send(TOPIC_REFUNDED, tx.getId(), event(
                "transactionId", tx.getId(),
                "senderAccountNumber", tx.getSenderAccountNumber(),
                "amount", tx.getAmount().toPlainString(),
                "reason", reason));
        log.info("Saga compensation complete: refunded {} to {}", tx.getAmount(), tx.getSenderAccountNumber());
    }

    /** Publish fraud.detected (account-service blocks the account), then refund the sender. */
    private void blockAccountAndCompensate(Transaction tx, String reason) {
        kafkaTemplate.send(TOPIC_FRAUD_DETECTED, tx.getSenderAccountNumber(), event(
                "transactionId", tx.getId(),
                "accountNumber", tx.getSenderAccountNumber(),
                "reason", reason));
        log.warn("{} published, account {} will be blocked", TOPIC_FRAUD_DETECTED, tx.getSenderAccountNumber());
        compensate(tx, reason, TransactionStatus.FLAGGED);
    }

    // ------------------------------------------------------------------ helpers

    private Transaction find(String transactionId) {
        return transactionRepository.findById(transactionId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND,
                        "Transaction not found: " + transactionId));
    }

    private static String otpKey(String transactionId) {
        return "verification:otp:" + transactionId;
    }

    /** Null-safe map builder: event("k1", v1, "k2", v2, ...). */
    private static Map<String, Object> event(Object... keyValues) {
        Map<String, Object> map = new HashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            map.put((String) keyValues[i], keyValues[i + 1]);
        }
        return map;
    }
}
