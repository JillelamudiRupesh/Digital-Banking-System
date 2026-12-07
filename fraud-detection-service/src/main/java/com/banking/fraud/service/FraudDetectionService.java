package com.banking.fraud.service;

import com.banking.fraud.client.AccountServiceClient;
import com.banking.fraud.model.FraudCheckResult;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

/**
 * Real-time fraud checks. Three patterns, evaluated in order:
 *  1. Velocity   - too many transactions in 60 seconds (scripted drain attack)
 *  2. Amount     - amount is N times the account's running average
 *  3. Balance    - amount is more than X% of the balance the sender had before this transfer
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class FraudDetectionService {

    private static final String TOPIC_VERIFICATION_REQUIRED = "verification.required";
    private static final String TOPIC_FRAUD_CHECK_CLEAN = "fraud.check.clean";

    private final StringRedisTemplate redisTemplate;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final AccountServiceClient accountServiceClient;

    @Value("${fraud.max-transactions-per-minute:5}")
    private int maxTransactionsPerMinute;

    @Value("${fraud.suspicious-amount-multiplier:5}")
    private double suspiciousAmountMultiplier;

    @Value("${fraud.max-balance-percentage:0.90}")
    private double maxBalancePercentage;

    /** Entry point: payload comes from the transaction.initiated event. */
    public void checkTransaction(Map<String, Object> payload) {
        String transactionId = (String) payload.get("transactionId");
        String accountNumber = (String) payload.get("senderAccountNumber");
        BigDecimal amount = new BigDecimal(payload.get("amount").toString());

        // transaction-service has ALREADY debited the sender, so add the amount back to get the
        // balance the user had when they pressed "send".
        BigDecimal balanceAfterDebit = accountServiceClient.getBalance(accountNumber);
        BigDecimal balanceBeforeDebit = balanceAfterDebit.add(amount);

        log.info("Checking transaction {} account={} amount={} balanceBefore={}",
                transactionId, accountNumber, amount, balanceBeforeDebit);

        FraudCheckResult result = performFraudChecks(accountNumber, amount, balanceBeforeDebit);

        if (result.isFraud()) {
            log.warn("Suspicious activity on account {}: {}. Requesting OTP verification.",
                    accountNumber, result.getReason());
            Map<String, Object> event = new HashMap<>();
            event.put("transactionId", transactionId);
            event.put("accountNumber", accountNumber);
            event.put("amount", amount.toPlainString());
            event.put("reason", result.getReason());
            kafkaTemplate.send(TOPIC_VERIFICATION_REQUIRED, transactionId, event);
        } else {
            log.info("Transaction {} is clean", transactionId);
            Map<String, Object> event = new HashMap<>();
            event.put("transactionId", transactionId);
            event.put("fraud", false);
            event.put("reason", null);
            kafkaTemplate.send(TOPIC_FRAUD_CHECK_CLEAN, transactionId, event);
        }
    }

    private FraudCheckResult performFraudChecks(String accountNumber, BigDecimal amount, BigDecimal balanceBeforeDebit) {
        if (isVelocityExceeded(accountNumber)) {
            return new FraudCheckResult(true, "Too many transactions in 60 seconds - velocity limit exceeded");
        }
        if (isAmountSuspicious(accountNumber, amount)) {
            return new FraudCheckResult(true,
                    "Unusual transaction amount - exceeds " + suspiciousAmountMultiplier + "x your average");
        }
        if (isBalanceCheckFailed(balanceBeforeDebit, amount)) {
            return new FraudCheckResult(true,
                    "Transaction exceeds " + Math.round(maxBalancePercentage * 100) + "% of account balance");
        }
        return new FraudCheckResult(false, null);
    }

    /** Pattern 1: counter in Redis with a 60 second expiry. */
    private boolean isVelocityExceeded(String accountNumber) {
        String key = "fraud:velocity:" + accountNumber;
        Long count = redisTemplate.opsForValue().increment(key);
        if (count != null && count == 1) {
            redisTemplate.expire(key, Duration.ofSeconds(60));
        }
        log.info("Velocity check account={} count={} (max {})", accountNumber, count, maxTransactionsPerMinute);
        return count != null && count > maxTransactionsPerMinute;
    }

    /** Pattern 2: compare against a running average kept in Redis. */
    private boolean isAmountSuspicious(String accountNumber, BigDecimal amount) {
        String key = "fraud:avg-amount:" + accountNumber;
        String averageStr = redisTemplate.opsForValue().get(key);

        if (averageStr == null) {                               // first transaction seen: nothing to compare with
            redisTemplate.opsForValue().set(key, amount.toPlainString());
            return false;
        }

        BigDecimal average = new BigDecimal(averageStr);
        BigDecimal threshold = average.multiply(BigDecimal.valueOf(suspiciousAmountMultiplier));
        boolean suspicious = amount.compareTo(threshold) > 0;

        // Only learn from normal transactions so an attacker cannot drag the average upwards.
        if (!suspicious) {
            BigDecimal newAverage = average.add(amount)
                    .divide(BigDecimal.valueOf(2), 2, RoundingMode.HALF_UP);
            redisTemplate.opsForValue().set(key, newAverage.toPlainString());
        }
        log.info("Amount check amount={} threshold={} suspicious={}", amount, threshold, suspicious);
        return suspicious;
    }

    /** Pattern 3: amount versus the balance before the transfer. */
    private boolean isBalanceCheckFailed(BigDecimal balanceBeforeDebit, BigDecimal amount) {
        BigDecimal maxAllowed = balanceBeforeDebit.multiply(BigDecimal.valueOf(maxBalancePercentage));
        boolean suspicious = amount.compareTo(maxAllowed) > 0;
        log.info("Balance check amount={} maxAllowed={} suspicious={}", amount, maxAllowed, suspicious);
        return suspicious;
    }
}
