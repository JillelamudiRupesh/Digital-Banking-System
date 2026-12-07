package com.banking.payment.controller;

import com.banking.payment.dto.CreatePaymentRequest;
import com.banking.payment.dto.PaymentOrderResponse;
import com.banking.payment.service.PaymentService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/v1/payments")
@RequiredArgsConstructor
public class PaymentController {

    private final PaymentService paymentService;

    @PostMapping("/create-order")
    public ResponseEntity<PaymentOrderResponse> createOrder(@Valid @RequestBody CreatePaymentRequest request) {
        return ResponseEntity.status(HttpStatus.CREATED).body(paymentService.createPaymentOrder(request));
    }

    /** Razorpay webhook endpoint. Takes the RAW body because the signature is computed over the exact bytes. */
    @PostMapping("/webhook")
    public ResponseEntity<String> handleWebhook(@RequestBody String rawBody,
                                                @RequestHeader(value = "X-Razorpay-Signature", required = false)
                                                String signature) {
        paymentService.handleWebhook(rawBody, signature);
        return ResponseEntity.ok("Webhook processed");
    }
}
