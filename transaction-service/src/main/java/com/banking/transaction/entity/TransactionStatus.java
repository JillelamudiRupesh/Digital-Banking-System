package com.banking.transaction.entity;

/**
 * Transaction life cycle.
 *
 * Clean transfer:      PENDING -> PROCESSING -> COMPLETED
 * Suspicious transfer: PROCESSING -> PENDING_VERIFICATION -> COMPLETED   (OTP correct)
 *                                                         -> FAILED      (OTP expired, refunded)
 *                                                         -> FLAGGED     (wrong OTP, account blocked, refunded)
 */
public enum TransactionStatus {
    PENDING,
    PROCESSING,
    PENDING_VERIFICATION,
    COMPLETED,
    FAILED,
    FLAGGED
}
