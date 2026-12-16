package com.nexabank.transaction.service;

import com.nexabank.transaction.client.AccountServiceClient;
import com.nexabank.transaction.dto.*;
import com.nexabank.transaction.event.TransactionCompletedEvent;
import com.nexabank.transaction.exception.AccountFrozenException;
import com.nexabank.transaction.exception.InsufficientFundsException;
import com.nexabank.transaction.exception.SagaCompensationException;
import com.nexabank.transaction.model.*;
import com.nexabank.transaction.repository.TransactionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Transaction Service — core money movement business logic.
 *
 * transfer() is a choreography SAGA with explicit compensation (ADR-001,
 * hardened 2026 study lab):
 *   Step 1  Validate both accounts via Feign (read-only, no compensation)
 *   Step 2  Local @Transactional: TRANSACTIONS + double-entry LEDGER_ENTRIES
 *           + OUTBOX row (ADR-002) commit/roll back atomically
 *   Step 3  Apply balance changes in account-service via Feign — these are
 *           OUTSIDE the DB tx, so @Transactional rollback cannot undo them.
 *           updateBalanceOrThrow() treats the circuit-breaker FROZEN
 *           fallback as a failure (previously it was silently ignored).
 *   Step 4  If any Step-3/4 action fails after a balance was changed, run
 *           COMPENSATING transactions in reverse order (restore the exact
 *           pre-saga balances), then throw SagaCompensationException.
 *           Compensation failure is logged at ERROR for manual reconciliation.
 *
 * Events are no longer sent to Kafka/ActiveMQ inline: OutboxService.enqueue()
 * writes the event in Step 2 and OutboxRelay publishes it after commit
 * (at-least-once; consumers dedupe on referenceNumber).
 *
 * Known remaining limitation (interview honesty): a JVM crash between a
 * successful Feign balance update and the local commit can still split
 * state — production fix is a persisted saga state table + recovery job
 * (or reserving balances inside account-service). The outbox closes the
 * event-loss/ghost-event holes; it does not make remote calls atomic.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class TransactionService {

    private final TransactionRepository transactionRepository;
    private final LedgerService ledgerService;
    private final AccountServiceClient accountServiceClient;
    private final OutboxService outboxService;

    @Transactional
    public TransactionResponse deposit(DepositRequest request, String customerEmail) {
        AccountServiceClient.BalanceResponse account =
                accountServiceClient.getBalance(request.getAccountId());
        validateAccountActive(request.getAccountId(), account.getStatus());

        Transaction txn = transactionRepository.save(Transaction.builder()
                .referenceNumber(UUID.randomUUID().toString())
                .sourceAccountId(request.getAccountId())
                .transactionType(TransactionType.DEPOSIT)
                .amount(request.getAmount())
                .status(TransactionStatus.COMPLETED)
                .description(request.getDescription())
                .completedAt(Instant.now())
                .createdBy(customerEmail)
                .build());

        BigDecimal newBalance = account.getBalance().add(request.getAmount());
        ledgerService.recordCredit(txn.getId(), request.getAccountId(),
                request.getAmount(), newBalance);

        // External step: balance already changed remotely if the next (local)
        // step fails, so compensate by restoring the pre-deposit balance.
        boolean balanceApplied = false;
        try {
            updateBalanceOrThrow(request.getAccountId(), newBalance);
            balanceApplied = true;
            enqueueEvent(txn, customerEmail);
        } catch (RuntimeException e) {
            if (balanceApplied) {
                compensate(request.getAccountId(), account.getBalance(),
                        "deposit " + txn.getReferenceNumber());
            }
            throw new SagaCompensationException(
                    "Deposit saga failed for account " + request.getAccountId(), e);
        }

        log.info("Deposit {} completed: ${} to account {}, new balance: {}",
                txn.getReferenceNumber(), request.getAmount(), request.getAccountId(), newBalance);
        return toResponse(txn);
    }

    @Transactional
    public TransactionResponse withdrawal(WithdrawalRequest request, String customerEmail) {
        AccountServiceClient.BalanceResponse account =
                accountServiceClient.getBalance(request.getAccountId());
        validateAccountActive(request.getAccountId(), account.getStatus());

        if (account.getBalance().compareTo(request.getAmount()) < 0) {
            throw new InsufficientFundsException(
                    request.getAccountId(), account.getBalance(), request.getAmount());
        }

        Transaction txn = transactionRepository.save(Transaction.builder()
                .referenceNumber(UUID.randomUUID().toString())
                .sourceAccountId(request.getAccountId())
                .transactionType(TransactionType.WITHDRAWAL)
                .amount(request.getAmount())
                .status(TransactionStatus.COMPLETED)
                .description(request.getDescription())
                .completedAt(Instant.now())
                .createdBy(customerEmail)
                .build());

        BigDecimal newBalance = account.getBalance().subtract(request.getAmount());
        ledgerService.recordDebit(txn.getId(), request.getAccountId(),
                request.getAmount(), newBalance);

        boolean balanceApplied = false;
        try {
            updateBalanceOrThrow(request.getAccountId(), newBalance);
            balanceApplied = true;
            enqueueEvent(txn, customerEmail);
        } catch (RuntimeException e) {
            if (balanceApplied) {
                compensate(request.getAccountId(), account.getBalance(),
                        "withdrawal " + txn.getReferenceNumber());
            }
            throw new SagaCompensationException(
                    "Withdrawal saga failed for account " + request.getAccountId(), e);
        }

        log.info("Withdrawal {} completed: ${} from account {}, new balance: {}",
                txn.getReferenceNumber(), request.getAmount(), request.getAccountId(), newBalance);
        return toResponse(txn);
    }

    /**
     * Transfer saga:
     *   debit source in account-service → credit dest in account-service.
     *   If the credit fails, COMPENSATE by re-crediting the source with its
     *   exact pre-saga balance. If the credit succeeded but the local outbox
     *   write fails, compensate BOTH accounts in reverse order.
     */
    @Transactional
    public TransactionResponse transfer(TransferRequest request, String customerEmail) {
        AccountServiceClient.BalanceResponse source =
                accountServiceClient.getBalance(request.getSourceAccountId());
        AccountServiceClient.BalanceResponse dest =
                accountServiceClient.getBalance(request.getDestAccountId());

        validateAccountActive(request.getSourceAccountId(), source.getStatus());
        validateAccountActive(request.getDestAccountId(), dest.getStatus());

        if (source.getBalance().compareTo(request.getAmount()) < 0) {
            throw new InsufficientFundsException(
                    request.getSourceAccountId(), source.getBalance(), request.getAmount());
        }

        Transaction txn = transactionRepository.save(Transaction.builder()
                .referenceNumber(UUID.randomUUID().toString())
                .sourceAccountId(request.getSourceAccountId())
                .destAccountId(request.getDestAccountId())
                .transactionType(TransactionType.TRANSFER)
                .amount(request.getAmount())
                .status(TransactionStatus.COMPLETED)
                .description(request.getDescription())
                .completedAt(Instant.now())
                .createdBy(customerEmail)
                .build());

        BigDecimal newSourceBalance = source.getBalance().subtract(request.getAmount());
        BigDecimal newDestBalance = dest.getBalance().add(request.getAmount());
        ledgerService.recordDebit(txn.getId(), request.getSourceAccountId(),
                request.getAmount(), newSourceBalance);
        ledgerService.recordCredit(txn.getId(), request.getDestAccountId(),
                request.getAmount(), newDestBalance);

        boolean sourceDebited = false;
        boolean destCredited = false;
        try {
            updateBalanceOrThrow(request.getSourceAccountId(), newSourceBalance);
            sourceDebited = true;
            updateBalanceOrThrow(request.getDestAccountId(), newDestBalance);
            destCredited = true;
            enqueueEvent(txn, customerEmail);
        } catch (RuntimeException e) {
            String saga = "transfer " + txn.getReferenceNumber();
            if (destCredited) {
                compensate(request.getDestAccountId(), dest.getBalance(), saga + " (dest reversal)");
            }
            if (sourceDebited) {
                compensate(request.getSourceAccountId(), source.getBalance(), saga + " (source reversal)");
            }
            throw new SagaCompensationException(
                    "Transfer saga failed and was compensated: " + saga
                            + " (sourceDebited=" + sourceDebited
                            + ", destCredited=" + destCredited + ")", e);
        }

        log.info("Transfer {} completed: ${} from {} to {}",
                txn.getReferenceNumber(), request.getAmount(),
                request.getSourceAccountId(), request.getDestAccountId());
        return toResponse(txn);
    }

    @Transactional(readOnly = true)
    public List<TransactionResponse> getTransactionsByAccount(Long accountId) {
        return transactionRepository.findBySourceAccountIdOrderByCreatedAtDesc(accountId)
                .stream().map(this::toResponse).toList();
    }

    /** ADR-002: write the event to the outbox in this local tx; relay publishes after commit. */
    private void enqueueEvent(Transaction txn, String customerEmail) {
        outboxService.enqueue(new TransactionCompletedEvent(
                txn.getId(), txn.getReferenceNumber(),
                txn.getSourceAccountId(), txn.getDestAccountId(),
                txn.getAmount(), txn.getCurrency(),
                txn.getTransactionType(), txn.getStatus(),
                customerEmail, Instant.now()
        ));
    }

    /**
     * Balance update that FAILS LOUDLY. The Feign fallback returns
     * status=FROZEN / balance=ZERO when account-service is unreachable —
     * the old code ignored the return value and reported success.
     */
    private void updateBalanceOrThrow(Long accountId, BigDecimal newBalance) {
        AccountServiceClient.BalanceResponse resp =
                accountServiceClient.updateBalance(accountId, Map.of("balance", newBalance));
        if (resp == null || "FROZEN".equals(resp.getStatus())) {
            throw new IllegalStateException("account-service balance update failed/unavailable"
                    + " for account " + accountId + " (fallback response: " + resp + ")");
        }
    }

    /**
     * Compensating transaction: restore an account to its exact pre-saga
     * balance. Best-effort by design — a failed compensation must not mask
     * the original failure, so it is logged at ERROR with the saga id for
     * manual reconciliation (the production equivalent is a DLQ/alert).
     */
    private void compensate(Long accountId, BigDecimal preSagaBalance, String sagaDescription) {
        try {
            updateBalanceOrThrow(accountId, preSagaBalance);
            log.warn("Saga compensation applied for {}: account {} restored to {}",
                    sagaDescription, accountId, preSagaBalance);
        } catch (RuntimeException compensationFailure) {
            log.error("MANUAL RECONCILIATION NEEDED — saga compensation failed for {}: "
                            + "account {} should be restored to {}, error: {}",
                    sagaDescription, accountId, preSagaBalance, compensationFailure.getMessage());
        }
    }

    private void validateAccountActive(Long accountId, String status) {
        if ("FROZEN".equals(status) || "CLOSED".equals(status)) {
            throw new AccountFrozenException(accountId);
        }
    }

    private TransactionResponse toResponse(Transaction t) {
        return TransactionResponse.builder()
                .id(t.getId())
                .referenceNumber(t.getReferenceNumber())
                .sourceAccountId(t.getSourceAccountId())
                .destAccountId(t.getDestAccountId())
                .transactionType(t.getTransactionType())
                .amount(t.getAmount())
                .currency(t.getCurrency())
                .status(t.getStatus())
                .description(t.getDescription())
                .createdAt(t.getCreatedAt())
                .completedAt(t.getCompletedAt())
                .build();
    }
}
