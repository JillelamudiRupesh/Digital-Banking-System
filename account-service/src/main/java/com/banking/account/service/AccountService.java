package com.banking.account.service;

import com.banking.account.dto.AccountResponse;
import com.banking.account.dto.CreateAccountRequest;
import com.banking.account.entity.Account;
import com.banking.account.entity.AccountStatus;
import com.banking.account.entity.AccountType;
import com.banking.account.repository.AccountRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import java.math.BigDecimal;
import java.security.SecureRandom;

/** Holds user bank data and performs every money movement (deduct, credit, refund). */
@Service
@Slf4j
@RequiredArgsConstructor
public class AccountService {

    private static final SecureRandom RANDOM = new SecureRandom();
    private static final long ACCOUNT_NUMBER_BOUND = 1_000_000_000_000L; // 10^12 -> up to 12 digits
    private static final BigDecimal SAVINGS_DAILY_LIMIT = new BigDecimal("100000");
    private static final BigDecimal OTHER_DAILY_LIMIT = new BigDecimal("500000");

    private final AccountRepository accountRepository;

    @Transactional
    public AccountResponse createAccount(CreateAccountRequest request) {
        log.info("Creating account for {}", request.getEmail());

        if (accountRepository.existsByEmail(request.getEmail())) {
            throw new ResponseStatusException(HttpStatus.CONFLICT,
                    "Account already exists for email: " + request.getEmail());
        }

        BigDecimal dailyLimit = request.getAccountType() == AccountType.SAVINGS
                ? SAVINGS_DAILY_LIMIT : OTHER_DAILY_LIMIT;

        Account account = Account.builder()
                .accountNumber(generateAccountNumber())
                .accountHolderName(request.getAccountHolderName())
                .email(request.getEmail())
                .phone(request.getPhone())
                .accountType(request.getAccountType())
                .status(AccountStatus.ACTIVE)
                .balance(request.getInitialDeposit())
                .dailyTransactionLimit(dailyLimit)
                .build();

        Account saved = accountRepository.save(account);
        log.info("Account created: {}", saved.getAccountNumber());
        return AccountResponse.from(saved);
    }

    @Transactional(readOnly = true)
    public AccountResponse getAccount(String accountNumber) {
        return AccountResponse.from(find(accountNumber));
    }

    @Transactional(readOnly = true)
    public BigDecimal getBalance(String accountNumber) {
        return find(accountNumber).getBalance();
    }

    /** Called when fraud.detected is consumed from Kafka. */
    @Transactional
    public void blockAccount(String accountNumber) {
        log.warn("Blocking account {}", accountNumber);
        Account account = findForUpdate(accountNumber);
        account.setStatus(AccountStatus.BLOCKED);
        accountRepository.save(account);
        log.warn("Account blocked: {}", accountNumber);
    }

    /** Saga step 1: debit the sender. Called by transaction-service (Feign). */
    @Transactional
    public void deductBalance(String accountNumber, BigDecimal amount) {
        requirePositive(amount);
        log.info("Deducting {} from {}", amount, accountNumber);
        Account account = findForUpdate(accountNumber);

        if (account.getStatus() != AccountStatus.ACTIVE) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Account is not active: " + accountNumber);
        }
        if (account.getBalance().compareTo(amount) < 0) {
            throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY,
                    "Insufficient funds for account: " + accountNumber);
        }
        account.setBalance(account.getBalance().subtract(amount));
        accountRepository.save(account);
        log.info("Balance updated for {}, new balance {}", accountNumber, account.getBalance());
    }

    /**
     * Credit receiver (transaction.completed) or refund sender (compensation).
     * Deliberately does NOT require ACTIVE: a refund must still work on an account that was just blocked.
     */
    @Transactional
    public void creditBalance(String accountNumber, BigDecimal amount) {
        requirePositive(amount);
        log.info("Crediting {} to {}", amount, accountNumber);
        Account account = findForUpdate(accountNumber);
        account.setBalance(account.getBalance().add(amount));
        accountRepository.save(account);
        log.info("Balance credited for {}, new balance {}", accountNumber, account.getBalance());
    }

    /** Unique 12-digit account number, zero padded. */
    private String generateAccountNumber() {
        String candidate;
        do {
            long n = Math.floorMod(RANDOM.nextLong(), ACCOUNT_NUMBER_BOUND);
            candidate = String.format("%012d", n);
        } while (accountRepository.existsByAccountNumber(candidate));
        return candidate;
    }

    private Account find(String accountNumber) {
        return accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND,
                        "Account not found: " + accountNumber));
    }

    private Account findForUpdate(String accountNumber) {
        return accountRepository.findByAccountNumberForUpdate(accountNumber)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND,
                        "Account not found: " + accountNumber));
    }

    private void requirePositive(BigDecimal amount) {
        if (amount == null || amount.signum() <= 0) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Amount must be positive");
        }
    }
}
