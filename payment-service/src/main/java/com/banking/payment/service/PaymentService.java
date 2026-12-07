package com.banking.payment.service;

import com.banking.payment.dto.CreatePaymentRequest;
import com.banking.payment.dto.PaymentOrderResponse;
import com.banking.payment.entity.Payment;
import com.banking.payment.entity.PaymentStatus;
import com.banking.payment.repository.PaymentRepository;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.razorpay.Order;
import com.razorpay.RazorpayClient;
import com.razorpay.RazorpayException;
import com.razorpay.Utils;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.json.JSONObject;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/**
 * External payments through Razorpay.
 *
 * Flow: create order at Razorpay -> save payment record -> return order to front end ->
 * front end shows Razorpay checkout -> user pays -> Razorpay calls our webhook ->
 * we update the payment and publish payment.completed / payment.failed.
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class PaymentService {

    private static final String TOPIC_PAYMENT_COMPLETED = "payment.completed";
    private static final String TOPIC_PAYMENT_FAILED = "payment.failed";

    private final PaymentRepository paymentRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final ObjectMapper objectMapper;

    @Value("${razorpay.key-id}")
    private String keyId;

    @Value("${razorpay.key-secret}")
    private String keySecret;

    @Value("${razorpay.webhook-secret}")
    private String webhookSecret;

    /** One currency only (INR, USD, ...). Your Razorpay account must have it enabled. */
    @Value("${payment.currency:INR}")
    private String currency;

    public PaymentOrderResponse createPaymentOrder(CreatePaymentRequest request) {
        log.info("Creating payment order for account {} amount {}", request.getAccountNumber(), request.getAmount());

        Order order;
        try {
            RazorpayClient client = new RazorpayClient(keyId, keySecret);

            // Razorpay wants the smallest currency unit: cents / paise (x100)
            long smallestUnit = request.getAmount()
                    .multiply(BigDecimal.valueOf(100))
                    .setScale(0, RoundingMode.HALF_UP)
                    .longValueExact();

            JSONObject orderRequest = new JSONObject();
            orderRequest.put("amount", smallestUnit);
            orderRequest.put("currency", currency);
            // receipt must be unique and <= 40 chars
            orderRequest.put("receipt", "rcpt_" + UUID.randomUUID().toString().replace("-", "").substring(0, 20));

            order = client.orders.create(orderRequest);
            log.info("Razorpay order created: {}", order.get("id").toString());
        } catch (RazorpayException e) {
            log.error("Razorpay order creation failed: {}", e.getMessage(), e);
            throw new ResponseStatusException(HttpStatus.BAD_GATEWAY, "Payment gateway error: " + e.getMessage());
        }

        Payment saved = paymentRepository.save(Payment.builder()
                .razorpayOrderId(order.get("id").toString())
                .accountNumber(request.getAccountNumber())
                .amount(request.getAmount())
                .currency(currency)
                .status(PaymentStatus.CREATED)
                .description(request.getDescription())
                .build());

        return new PaymentOrderResponse(saved.getId(), saved.getRazorpayOrderId(), saved.getAmount(),
                saved.getCurrency(), saved.getStatus().name(), keyId);
    }

    /**
     * Razorpay webhook. The signature header proves the call really came from Razorpay,
     * so nobody can fake a "payment.captured" event.
     */
    public void handleWebhook(String rawBody, String signature) {
        try {
            if (signature == null || !Utils.verifyWebhookSignature(rawBody, signature, webhookSecret)) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid webhook signature");
            }
        } catch (RazorpayException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid webhook signature");
        }

        Map<String, Object> payload;
        try {
            payload = objectMapper.readValue(rawBody, new TypeReference<>() { });
        } catch (Exception e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Malformed webhook body");
        }

        String event = (String) payload.get("event");
        log.info("Received Razorpay webhook: {}", event);

        if ("payment.captured".equals(event)) {
            handlePaymentSuccess(payload);
        } else if ("payment.failed".equals(event)) {
            handlePaymentFailure(payload);
        } else {
            log.info("Ignoring webhook event {}", event);
        }
    }

    private void handlePaymentSuccess(Map<String, Object> payload) {
        try {
            Map<String, Object> data = extractPaymentData(payload);
            String orderId = (String) data.get("order_id");
            String paymentId = (String) data.get("id");

            Payment payment = paymentRepository.findByRazorpayOrderId(orderId)
                    .orElseThrow(() -> new RuntimeException("Payment not found for order " + orderId));

            if (payment.getStatus() == PaymentStatus.COMPLETED) {   // webhooks can be delivered twice
                log.info("Payment {} already completed, ignoring duplicate webhook", payment.getId());
                return;
            }
            payment.setRazorpayPaymentId(paymentId);
            payment.setStatus(PaymentStatus.COMPLETED);
            paymentRepository.save(payment);

            Map<String, Object> event = new HashMap<>();
            event.put("paymentId", payment.getId());
            event.put("accountNumber", payment.getAccountNumber());
            event.put("amount", payment.getAmount().toPlainString());
            event.put("razorpayPaymentId", paymentId);
            kafkaTemplate.send(TOPIC_PAYMENT_COMPLETED, payment.getId(), event);
            log.info("Payment completed: {}", payment.getId());
        } catch (Exception e) {
            log.error("Error handling payment success: {}", e.getMessage(), e);
        }
    }

    private void handlePaymentFailure(Map<String, Object> payload) {
        try {
            Map<String, Object> data = extractPaymentData(payload);
            String orderId = (String) data.get("order_id");

            Payment payment = paymentRepository.findByRazorpayOrderId(orderId)
                    .orElseThrow(() -> new RuntimeException("Payment not found for order " + orderId));

            payment.setStatus(PaymentStatus.FAILED);
            payment.setFailureReason("Payment failed via Razorpay");
            paymentRepository.save(payment);

            Map<String, Object> event = new HashMap<>();
            event.put("paymentId", payment.getId());
            event.put("accountNumber", payment.getAccountNumber());
            event.put("amount", payment.getAmount().toPlainString());
            event.put("reason", "Payment failed via Razorpay");
            kafkaTemplate.send(TOPIC_PAYMENT_FAILED, payment.getId(), event);
            log.warn("Payment failed: {}", payment.getId());
        } catch (Exception e) {
            log.error("Error handling payment failure: {}", e.getMessage(), e);
        }
    }

    /** payload.payload.payment.entity  ->  { id, order_id, ... } */
    @SuppressWarnings("unchecked")
    private Map<String, Object> extractPaymentData(Map<String, Object> payload) {
        Map<String, Object> inner = (Map<String, Object>) payload.get("payload");
        Map<String, Object> paymentWrapper = (Map<String, Object>) inner.get("payment");
        return (Map<String, Object>) paymentWrapper.get("entity");
    }
}
