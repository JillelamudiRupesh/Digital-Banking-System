# Digital Banking System

[![Java](https://img.shields.io/badge/Java-17-orange)](https://adoptium.net/)
[![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.2-brightgreen)](https://spring.io/projects/spring-boot)
[![Kafka](https://img.shields.io/badge/Apache%20Kafka-KRaft-black)](https://kafka.apache.org/)
[![Redis](https://img.shields.io/badge/Redis-7-red)](https://redis.io/)
[![MySQL](https://img.shields.io/badge/MySQL-8-blue)](https://www.mysql.com/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

A microservices banking backend that moves money safely across services with the **SAGA pattern**
and stops suspicious transfers with **real-time fraud detection** and **OTP verification**.

Six Spring Boot services talk over REST and Kafka. Each service owns its own database. Every transfer has an
undo step (a refund), so money is never lost when something fails halfway.

> Built to learn distributed-systems patterns: orchestrated saga, compensating transactions, event-driven
> design, idempotent consumers, rate limiting, and webhook signature verification.

---

## Table of contents

- [Features](#features)
- [Architecture](#architecture)
- [How a transfer works](#how-a-transfer-works)
- [Tech stack](#tech-stack)
- [Getting started](#getting-started)
- [API reference](#api-reference)
- [Try it](#try-it)
- [Fraud rules](#fraud-rules)
- [External payments (Razorpay)](#external-payments-razorpay)
- [Configuration](#configuration)
- [Project structure](#project-structure)
- [Design decisions](#design-decisions)
- [Known limitations and roadmap](#known-limitations-and-roadmap)
- [Troubleshooting](#troubleshooting)

---

## Features

- **Account management:** create accounts with unique 12-digit numbers, balances, daily limits, block/unblock status
- **Money transfers with a SAGA:** debit, fraud check, credit, with automatic refund (compensation) on failure
- **Real-time fraud detection:** velocity, unusual amount, and balance-percentage rules, configurable
- **OTP verification:** suspicious transfers wait for an OTP (stored in Redis, 5 minute expiry)
- **Automatic protection:** wrong OTP blocks the account and refunds the sender
- **API gateway:** single entry point with per-IP rate limiting backed by Redis
- **Event-driven alerts:** debit, credit, OTP, fraud, refund and payment notifications through Kafka
- **External payments:** Razorpay orders and a signature-verified webhook
- **Safe money handling:** row-level locks on balance updates, idempotency guards on consumers

## Architecture

```mermaid
flowchart LR
    Client([Client]) --> GW["API Gateway :8080<br/>Redis rate limiter"]
    GW --> ACC["Account Service :8081"]
    GW --> TXN["Transaction Service :8082<br/>Saga orchestrator"]
    GW --> PAY["Payment Service :8083"]

    TXN -. "REST (Feign)" .-> ACC
    FRD -. "REST (Feign)" .-> ACC

    ACC <--> K{{"Apache Kafka"}}
    TXN <--> K
    PAY --> K
    K <--> FRD["Fraud Detection :8084"]
    K --> NOT["Notification :8085"]

    ACC --- DB1[("account_db")]
    TXN --- DB2[("transaction_db")]
    PAY --- DB3[("payment_db")]
    TXN --- R[("Redis<br/>OTPs")]
    FRD --- R2[("Redis<br/>counters")]
```

| Service | Port | Responsibility | Data |
|---|---|---|---|
| `api-gateway` | 8080 | Routing and rate limiting | Redis |
| `account-service` | 8081 | Accounts, balances, **all** money movement, blocking | MySQL `account_db` |
| `transaction-service` | 8082 | Saga orchestrator, OTP generation and verification | MySQL `transaction_db`, Redis |
| `payment-service` | 8083 | Razorpay orders and webhook | MySQL `payment_db` |
| `fraud-detection-service` | 8084 | Runs the fraud rules on each transfer | Redis |
| `notification-service` | 8085 | Sends alerts (logged for now) | none |

Services call each other **synchronously (Feign)** when they need an immediate answer (debit, refund, balance)
and **asynchronously (Kafka)** for everything that can happen afterwards.

### Kafka topics

| Topic | Published by | Consumed by |
|---|---|---|
| `transaction.initiated` | transaction | fraud-detection |
| `fraud.check.clean` | fraud-detection | transaction |
| `verification.required` | fraud-detection | transaction |
| `transaction.otp.generated` | transaction | notification |
| `transaction.completed` | transaction | account, notification |
| `transaction.refunded` | transaction | notification |
| `fraud.detected` | transaction | account, notification |
| `payment.completed`, `payment.failed` | payment | notification |

## How a transfer works

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant T as Transaction Service
    participant A as Account Service
    participant K as Kafka
    participant F as Fraud Detection
    participant N as Notification

    C->>T: POST /transactions/transfer
    T->>A: debit sender (Feign)
    T->>K: transaction.initiated
    T-->>C: 201 (status PROCESSING)
    K->>F: transaction.initiated

    alt clean
        F->>K: fraud.check.clean
        K->>T: fraud.check.clean
        T->>K: transaction.completed
        K->>A: credit receiver
        K->>N: debit and credit alerts
    else suspicious
        F->>K: verification.required
        K->>T: verification.required
        T->>T: generate OTP (Redis, 5 min)
        T->>K: transaction.otp.generated
        K->>N: send OTP
        C->>T: POST /transactions/{id}/verify?otp=...
        alt correct OTP
            T->>K: transaction.completed
        else expired or wrong OTP
            T->>A: refund sender (compensation)
            T->>K: transaction.refunded
        end
    end
```

### Transaction status life cycle

| Path | Statuses |
|---|---|
| Clean transfer | `PROCESSING` → `COMPLETED` |
| Suspicious, correct OTP | `PROCESSING` → `PENDING_VERIFICATION` → `COMPLETED` |
| Suspicious, expired OTP | `PENDING_VERIFICATION` → `FAILED` (refunded) |
| Suspicious, wrong OTP | `PENDING_VERIFICATION` → `FLAGGED` (account blocked, refunded) |

## Tech stack

Java 17, Spring Boot 3.2, Spring Cloud (OpenFeign, Gateway), Spring Data JPA / Hibernate, Apache Kafka (KRaft mode),
Redis, MySQL 8, Razorpay Java SDK, Lombok, Maven, Docker Compose.

## Getting started

### Prerequisites

- Java 17
- Maven 3.9+ (`brew install maven` on macOS)
- Docker Desktop

### 1. Clone and start the infrastructure

```bash
git clone https://github.com/<your-username>/digital-banking-system.git
cd digital-banking-system

docker compose up -d      # Kafka (KRaft), Redis, MySQL (root / root)
```

### 2. Build

```bash
mvn -DskipTests package
```

### 3. Run the services

Open one terminal per service. Start `account-service` first.

```bash
cd account-service         && mvn spring-boot:run -Dspring-boot.run.jvmArguments="-Xmx256m"
cd transaction-service     && mvn spring-boot:run -Dspring-boot.run.jvmArguments="-Xmx256m"
cd fraud-detection-service && mvn spring-boot:run -Dspring-boot.run.jvmArguments="-Xmx256m"
cd notification-service    && mvn spring-boot:run -Dspring-boot.run.jvmArguments="-Xmx256m"
cd api-gateway             && mvn spring-boot:run -Dspring-boot.run.jvmArguments="-Xmx256m"
cd payment-service         && mvn spring-boot:run -Dspring-boot.run.jvmArguments="-Xmx256m"   # optional
```

`-Xmx256m` keeps each JVM small, which helps on laptops with 8 GB of RAM. `payment-service` is only needed for
[external payments](#external-payments-razorpay).

To stop everything: `Ctrl+C` in each terminal, then `docker compose down` (add `-v` to wipe MySQL and Kafka data).

## API reference

All calls go through the gateway at `http://localhost:8080`.

### Accounts

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/api/v1/accounts` | Create an account |
| `GET` | `/api/v1/accounts/{accountNumber}` | Get an account |
| `GET` | `/api/v1/accounts/{accountNumber}/balance` | Get the balance |

`deduct`, `credit` and `block` also exist on `account-service`, but they are **internal**: the gateway does not
route them, so they can only be reached by other services.

### Transactions

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/api/v1/transactions/transfer` | Start a transfer (runs the saga) |
| `GET` | `/api/v1/transactions/{transactionId}` | Get a transaction |
| `GET` | `/api/v1/transactions/account/{accountNumber}` | History (sent and received), newest first |
| `POST` | `/api/v1/transactions/{transactionId}/verify?otp=123456` | Verify the OTP of a suspicious transfer |

### Payments

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/api/v1/payments/create-order` | Create a Razorpay order |
| `POST` | `/api/v1/payments/webhook` | Razorpay webhook (signature required) |

## Try it

```bash
# 1. Create two accounts
curl -s -X POST localhost:8080/api/v1/accounts -H 'Content-Type: application/json' -d '{
  "accountHolderName":"John Doe","email":"john@testmail.com","phone":"9999999999",
  "accountType":"SAVINGS","initialDeposit":10000}'

curl -s -X POST localhost:8080/api/v1/accounts -H 'Content-Type: application/json' -d '{
  "accountHolderName":"Jane Doe","email":"jane@testmail.com","phone":"8888888888",
  "accountType":"SAVINGS","initialDeposit":6000}'

# 2. Happy path (use the accountNumber values returned above)
curl -s -X POST localhost:8080/api/v1/transactions/transfer -H 'Content-Type: application/json' -d '{
  "senderAccountNumber":"SENDER","receiverAccountNumber":"RECEIVER",
  "amount":600,"description":"test transfer"}'

# 3. Check balances
curl -s localhost:8080/api/v1/accounts/SENDER/balance
curl -s localhost:8080/api/v1/accounts/RECEIVER/balance
```

The `notification-service` console prints the debit and credit alerts.

**Trigger the velocity rule:** send the same transfer 6 times within a minute. The 6th is held with status
`PENDING_VERIFICATION`, and `notification-service` logs an alert containing the OTP. Then:

```bash
curl -s -X POST "localhost:8080/api/v1/transactions/TRANSACTION_ID/verify?otp=123456"
```

| You send | Result |
|---|---|
| The correct OTP | Transfer completes, receiver credited |
| A wrong OTP | Sender account blocked, amount refunded, status `FLAGGED` |
| Any OTP after 5 minutes | Amount refunded, status `FAILED` |

## Fraud rules

Rules run in order and the first match holds the transfer for OTP verification. Thresholds live in
`fraud-detection-service/src/main/resources/application.yml`.

| Rule | Default | How it works |
|---|---|---|
| Velocity | more than 5 per 60 s | Redis counter per account with a 60 s expiry |
| Unusual amount | above 5x average | Running average per account in Redis; only normal transfers update it |
| Balance percentage | above 90% | Amount compared with the balance **before** the transfer |

```yaml
fraud:
  max-transactions-per-minute: 5
  suspicious-amount-multiplier: 5
  max-balance-percentage: 0.90
```

## External payments (Razorpay)

Uses Razorpay **test mode**, so no real money moves.

```bash
export RAZORPAY_KEY_ID=rzp_test_xxxxxxxx
export RAZORPAY_KEY_SECRET=xxxxxxxx
export RAZORPAY_WEBHOOK_SECRET=any-long-random-string

cd payment-service && mvn spring-boot:run
```

1. Open `payment-demo.html` in a browser, enter an account number and amount, and pay with a Razorpay test card.
2. Razorpay reports the final result to `/api/v1/payments/webhook`. That needs a **public HTTPS URL**, so for local
   testing expose port 8080 with a tunnel (ngrok or cloudflared) and register
   `https://<your-tunnel>/api/v1/payments/webhook` in the Razorpay dashboard, using the same webhook secret and
   the `payment.captured` and `payment.failed` events.
3. Razorpay test accounts use INR by default. Change `payment.currency` only if the currency is enabled on your account.

> Never commit real API keys. The service reads them from environment variables.

## Configuration

| Setting | Where | Default |
|---|---|---|
| MySQL user / password | env `DB_USERNAME`, `DB_PASSWORD` | `root` / `root` |
| Kafka | each `application.yml` | `localhost:9092` |
| Redis | each `application.yml` | `localhost:6379` |
| Razorpay keys | env `RAZORPAY_KEY_ID`, `RAZORPAY_KEY_SECRET`, `RAZORPAY_WEBHOOK_SECRET` | placeholders |
| Rate limits | `api-gateway/.../application.yml` | 10 req/s (burst 20), payments 5 req/s (burst 10) |
| OTP expiry | `TransactionService` | 5 minutes |

Each service uses its own Kafka consumer group id (`account-service-group`, `transaction-service-group`,
`fraud-detection-group`, `notification-service-group`). Keep them unique.

## Project structure

```
digital-banking-system/
├── docker-compose.yml          Kafka (KRaft), Redis, MySQL
├── pom.xml                     Aggregator: build everything with one command
├── payment-demo.html           Razorpay checkout test page
├── api-gateway/                Routing + Redis rate limiter
├── account-service/            Accounts, balances, money movement
├── transaction-service/        Saga orchestrator, OTP
├── fraud-detection-service/    Fraud rules
├── notification-service/        Alerts
└── payment-service/            Razorpay integration
```

Each service follows `controller → service → repository`, with `entity`, `dto`, `consumer` (Kafka listeners) and
`client` (Feign) packages where needed.

## Design decisions

- **Orchestrated saga:** `transaction-service` decides the next step, which keeps the flow in one place.
- **Compensation instead of rollback:** each service commits locally, so the undo step is an explicit refund.
- **Credit works on blocked accounts:** otherwise the refund after a wrong OTP would fail.
- **Row locks on balances:** `PESSIMISTIC_WRITE` prevents concurrent updates from overwriting each other.
- **Idempotency guards:** consumers act only when the transaction is in the expected status, so redelivered
  events do not credit twice.
- **Pre-transfer balance in the fraud check:** the sender is debited before the check runs, so the service adds
  the amount back before applying the percentage rule.
- **Receiver validated first:** a transfer to a non-existent account fails before any money moves.
- **Internal endpoints not exposed:** the gateway only routes the public account endpoints.
- **Amounts travel as strings in Kafka events**, avoiding floating point errors.
- **OTP from `SecureRandom`**, and the Razorpay webhook signature is verified.

## Known limitations and roadmap

- [ ] Refund transfers whose OTP was never verified (a scheduled job that sweeps expired `PENDING_VERIFICATION`)
- [ ] Authentication and authorization (Spring Security + JWT) and ownership checks on accounts
- [ ] Idempotency keys and a processed-events table for Kafka consumers, plus retries and a dead-letter topic
- [ ] Transactional outbox so "debit + publish" is atomic
- [ ] Enforce the daily transaction limit (stored but not yet checked)
- [ ] Allow a few OTP attempts before blocking the account
- [ ] Real SMS / email delivery (Twilio, JavaMail) instead of logging
- [ ] External payments that debit the account balance
- [ ] Unit and integration tests (Testcontainers for Kafka, Redis, MySQL)
- [ ] Dockerfiles for each service and a full `docker compose` run
- [ ] Service discovery and centralized configuration

## Troubleshooting

| Problem | Fix |
|---|---|
| `Connection refused` to `localhost:9092`, `6379` or `3306` | Run `docker compose up -d` and check `docker compose ps` |
| `Port 808x already in use` | Stop the old process or change `server.port` in that service |
| Consumers never receive events | Check every service has a **unique** consumer group id |
| Old events replayed after wiping MySQL | Also reset Kafka: `docker compose down -v` |
| HTTP 429 | The gateway rate limit was hit; wait a second or raise the limit |
| Razorpay "currency not supported" | Use INR, or enable the currency in the Razorpay dashboard |
| Webhook returns 400 | The webhook secret differs between Razorpay and `RAZORPAY_WEBHOOK_SECRET` |

