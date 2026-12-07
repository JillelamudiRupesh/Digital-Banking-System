package com.banking.notification.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.util.Map;

/**
 * Consumes every money-movement event and alerts the user.
 * For now alerts are written to the log. Replace sendAlert() with Twilio (SMS/WhatsApp)
 * or JavaMail to send real notifications.
 */
@Service
@Slf4j
public class NotificationService {

    @KafkaListener(topics = "transaction.otp.generated")
    public void consumeOtpGenerated(@Payload Map<String, Object> payload) {
        try {
            String accountNumber = str(payload, "accountNumber");
            String transactionId = str(payload, "transactionId");
            String amount = str(payload, "amount");
            String reason = str(payload, "reason");
            String otp = str(payload, "otp");
            String expiry = str(payload, "otpExpiryMinutes");

            sendAlert(accountNumber, "Transaction verification required",
                    String.format("Suspicious activity detected on your account. Reason: %s. "
                                    + "A transaction of %s is pending verification (transaction id: %s). "
                                    + "Your OTP is %s and is valid for %s minutes. "
                                    + "If this wasn't you, ignore this message.",
                            reason, amount, transactionId, otp, expiry));
        } catch (Exception e) {
            log.error("Error sending OTP notification: {}", e.getMessage(), e);
        }
    }

    @KafkaListener(topics = "transaction.completed")
    public void consumeTransactionCompleted(@Payload Map<String, Object> payload) {
        try {
            String sender = str(payload, "senderAccountNumber");
            String receiver = str(payload, "receiverAccountNumber");
            String amount = str(payload, "amount");

            sendAlert(sender, "Debit alert",
                    String.format("%s debited from account %s", amount, sender));
            sendAlert(receiver, "Credit alert",
                    String.format("%s credited to account %s", amount, receiver));
        } catch (Exception e) {
            log.error("Error sending transaction notification: {}", e.getMessage(), e);
        }
    }

    @KafkaListener(topics = "fraud.detected")
    public void consumeFraudDetected(@Payload Map<String, Object> payload) {
        try {
            String accountNumber = str(payload, "accountNumber");
            String reason = str(payload, "reason");

            sendAlert(accountNumber, "Suspicious activity detected",
                    String.format("Your account %s has been blocked. Reason: %s. "
                            + "Please contact your bank immediately.", accountNumber, reason));
        } catch (Exception e) {
            log.error("Error sending fraud alert: {}", e.getMessage(), e);
        }
    }

    @KafkaListener(topics = "transaction.refunded")
    public void consumeTransactionRefunded(@Payload Map<String, Object> payload) {
        try {
            String sender = str(payload, "senderAccountNumber");
            String amount = str(payload, "amount");
            String reason = str(payload, "reason");

            sendAlert(sender, "Refund processed",
                    String.format("Your transaction of %s was cancelled (reason: %s). "
                            + "%s has been refunded to account %s.", amount, reason, amount, sender));
        } catch (Exception e) {
            log.error("Error sending refund notification: {}", e.getMessage(), e);
        }
    }

    @KafkaListener(topics = "payment.completed")
    public void consumePaymentCompleted(@Payload Map<String, Object> payload) {
        try {
            String accountNumber = str(payload, "accountNumber");
            String amount = str(payload, "amount");
            String razorpayPaymentId = str(payload, "razorpayPaymentId");

            sendAlert(accountNumber, "Payment successful",
                    String.format("Payment of %s is completed. Razorpay payment id: %s",
                            amount, razorpayPaymentId));
        } catch (Exception e) {
            log.error("Error sending payment notification: {}", e.getMessage(), e);
        }
    }

    @KafkaListener(topics = "payment.failed")
    public void consumePaymentFailed(@Payload Map<String, Object> payload) {
        try {
            String accountNumber = str(payload, "accountNumber");
            String amount = str(payload, "amount");

            sendAlert(accountNumber, "Payment failed",
                    String.format("Your payment of %s could not be processed. "
                            + "Please try again or contact support.", amount));
        } catch (Exception e) {
            log.error("Error sending payment failure notification: {}", e.getMessage(), e);
        }
    }

    /** One method for every alert type: debit, credit, fraud, OTP, refund, payment. */
    private void sendAlert(String accountNumber, String subject, String message) {
        log.info("==================== ALERT ====================");
        log.info("Account : {}", accountNumber);
        log.info("Subject : {}", subject);
        log.info("Message : {}", message);
        log.info("===============================================");
    }

    private static String str(Map<String, Object> payload, String key) {
        Object value = payload.get(key);
        return value == null ? "" : value.toString();
    }
}
