package com.banking.transaction.dto;

import com.banking.transaction.entity.Transaction;
import com.banking.transaction.entity.TransactionStatus;
import com.banking.transaction.entity.TransactionType;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class TransactionResponse {
    private String id;
    private String senderAccountNumber;
    private String receiverAccountNumber;
    private BigDecimal amount;
    private TransactionType type;
    private TransactionStatus status;
    private String description;
    private String failureReason;
    private String referenceNumber;
    private LocalDateTime createdAt;
    private LocalDateTime completedAt;

    public static TransactionResponse from(Transaction t) {
        return new TransactionResponse(t.getId(), t.getSenderAccountNumber(), t.getReceiverAccountNumber(),
                t.getAmount(), t.getType(), t.getStatus(), t.getDescription(), t.getFailureReason(),
                t.getReferenceNumber(), t.getCreatedAt(), t.getCompletedAt());
    }
}
