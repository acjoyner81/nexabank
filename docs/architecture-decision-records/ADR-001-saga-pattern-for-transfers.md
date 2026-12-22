# ADR-001: Saga Pattern for Distributed Transfer Transactions

**Status:** Accepted — PARTIALLY SUPERSEDED by ADR-002 (implemented 2026-12-16)  
**Update:** (1) Kafka/ActiveMQ are no longer published inline inside `@Transactional` — events go through the transactional outbox (ADR-002), eliminating ghost/lost events. (2) Compensation is now REAL for the Feign balance step: `TransactionService.updateBalanceOrThrow()` treats the circuit-breaker FROZEN fallback as a failure (previously ignored) and `compensate()` restores exact pre-saga balances in reverse order before throwing `SagaCompensationException`. RESOLVED (2026-12-22): a JVM crash between a successful Feign update and the local commit is now handled — every saga persists a `TX_SAGA_STATES` row (`SagaState`, `SagaStateService.begin`) in its own committed transaction before any remote balance update; `SagaStateRecoveryRunner` (startup `ApplicationReadyEvent` listener) rolls remote balance changes back to the pre-saga snapshot when the local transaction never committed, or marks the saga COMPLETED when it did. Failure paths call `SagaStateService.rollback(txRef)`.  
**Date:** 2024-11-01  
**Deciders:** Architecture Lead, Transaction Squad Lead  
**Ticket:** NEXA-89

---

## Context

The `transfer` operation in `transaction-service` touches multiple systems:
1. Reads account balance from `account-service` (Feign HTTP call)
2. Writes `TRANSACTIONS` record in the transaction-service database
3. Writes two `LEDGER_ENTRIES` records in the transaction-service database
4. Writes a `TransactionCompletedEvent` row to the OUTBOX (`OUTBOX_EVENTS`, ADR-002) — published to Kafka/ActiveMQ by the polling relay after the local commit
5. (Removed: inline Kafka/ActiveMQ publishes are gone; superseded by ADR-002 outbox)

A traditional ACID transaction cannot span across a Feign HTTP call or a Kafka publish — these are network operations outside the database transaction scope. This raises the question: **how do we guarantee consistency across these steps when any one of them can fail?**

Three options were considered:

### Option A: Two-Phase Commit (2PC / XA Transaction)
Use a distributed transaction coordinator (e.g., Atomikos, Narayana) to lock all participating resources until all steps commit.

**Rejected because:**
- Not supported by Kafka (Kafka transactions exist but are complex and have performance overhead)
- XA transactions create distributed locks that block all participants — catastrophic at high volume
- Spring Boot + Kafka + JMS XA adds significant operational complexity
- Anti-pattern for microservices: tight coupling at the data layer defeats the purpose of independent services

### Option B: Outbox Pattern with Polling Publisher
Write the event to an `OUTBOX` table in the same local DB transaction as the `TRANSACTIONS` write. A separate polling process reads the outbox and publishes to Kafka/ActiveMQ, then deletes the outbox record.

**Not chosen for initial implementation because:**
- Adds an `OUTBOX` table and a polling publisher process to maintain
- Increases complexity for the initial MVP
- Appropriate for production hardening (see ADR-002)

### Option C: Saga Pattern (Chosen)
Break the operation into sequential steps, each with a compensating action. Use Spring's `@Transactional` to atomically handle the local database steps. Accept that the Kafka/JMS publish is "at most once" in the initial implementation.

---

## Decision

Implement the transfer as a **Choreography-based Saga** with local transaction rollback via `@Transactional`.

```
Transfer Saga Steps (current, hardened 2026-12-22):
  0. Persist saga intent (TX_SAGA_STATES row, own committed tx — SagaStateService.begin)
  1. Validate source account balance (Feign → account-service)
     Compensating action: none (read-only)
  2. BEGIN local @Transactional
     a. Persist TRANSACTIONS row (status=PENDING)
     b. Persist two LEDGER_ENTRIES rows (DEBIT + CREDIT)
     c. Write OUTBOX row (ADR-002) — published by OutboxRelay after commit
     d. Update TRANSACTIONS row status → COMPLETED
     If any of a–d throws → Spring rolls back a, b, d atomically
  3. END @Transactional — commit
  4. Apply remote (Feign) balance changes in account-service
     (updateBalanceOrThrow for source then dest) — outside the DB tx
  5. On failure after step 4: compensate BOTH accounts in reverse order
     (restore exact pre-saga balances), then `SagaStateService.rollback(txRef)`
  6. On success: `SagaStateService.complete(txRef)` joins the local tx
```

**Resolved limitations (2026-12-22):**
- Inline Kafka/ActiveMQ publishes inside the `@Transactional` boundary: resolved by ADR-002 (outbox) — the outbox closes ghost/lost event windows.
- Crash between a remote (Feign) update and the local commit: resolved by the saga-intent table `TX_SAGA_STATES` + `SagaStateRecoveryRunner` (see Update).

---

## Consequences

**Positive:**
- Simple to implement with `@Transactional` — no distributed transaction coordinator
- Matches how most banking microservices handle this in the real world at the service-layer level
- The compensating rollback for DB steps is automatic (Spring handles it)
- Clear, readable `TransactionService.transfer()` method

**Negative:**
- Remote (Feign) balance updates are outside the DB transaction, so a crash can split state (remote changed, local tx rolled back) — resolved by `TX_SAGA_STATES` + `SagaStateRecoveryRunner`
- The "at least once / at most once" ambiguity for events is the exact problem the Outbox pattern solves (ADR-002)

**Mitigations in place:**
- `OUTBOX_EVENTS` table — events published only after the local commit; duplicates handled by consumer dedupe on `referenceNumber`
- `CORRELATION_ID` column on `NOTIFICATIONS` table — allows idempotent processing (if a duplicate event arrives, check by `CORRELATION_ID` before inserting)
- `REFERENCE_NUMBER UNIQUE` constraint on `TRANSACTIONS` — prevents duplicate transaction records
- `TX_SAGA_STATES` saga-intent rows with pre-saga balance snapshots — startup recovery rolls remote changes back to the snapshot if the local tx never committed

---

## Review Trigger

This ADR should be revisited when:
- Transaction volume exceeds 100 TPS in any environment
- A duplicate notification incident is reported in production
- The Outbox pattern (ADR-002) is implemented
- The saga crash-recovery work (V4 `TX_SAGA_STATES`) changes again
