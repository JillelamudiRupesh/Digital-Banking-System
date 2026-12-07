package com.banking.account.entity;

/** Account life cycle: ACTIVE -> BLOCKED (fraud) or CLOSED. Only ACTIVE accounts can send money. */
public enum AccountStatus {
    ACTIVE,
    BLOCKED,
    CLOSED
}
