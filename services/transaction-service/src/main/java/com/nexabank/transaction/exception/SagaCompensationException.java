package com.nexabank.transaction.exception;

/**
 * Thrown when a saga step fails AFTER a compensating action has been run
 * (or attempted). Carries the original failure as cause.
 *
 * Interview point: @Transactional rollback only undoes DB writes. It cannot
 * undo a Feign balance update in account-service — that needs an explicit
 * compensating transaction (reverse the balance), which TransactionService
 * runs before throwing this. If compensation itself fails, it is logged at
 * ERROR for manual reconciliation (see TransactionService.compensate()).
 */
public class SagaCompensationException extends RuntimeException {
    public SagaCompensationException(String message, Throwable cause) {
        super(message, cause);
    }
}
