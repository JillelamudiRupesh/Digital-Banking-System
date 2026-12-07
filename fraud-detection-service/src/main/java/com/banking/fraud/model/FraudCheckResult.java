package com.banking.fraud.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/** fraud = true means "suspicious, ask the user to verify" (not a confirmed fraud). */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class FraudCheckResult {
    private boolean fraud;
    private String reason;
}
