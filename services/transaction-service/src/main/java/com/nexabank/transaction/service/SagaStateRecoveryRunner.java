package com.nexabank.transaction.service;

import com.nexabank.transaction.client.AccountServiceClient;
import com.nexabank.transaction.model.SagaState;
import com.nexabank.transaction.repository.TransactionRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

/**
 * Crash-recovery for saga intents (ADR-001 hardening, quiz Q5).
 *
 * Runs once at startup. For every saga left RUNNING:
 *  - if the local transaction (TRANSACTIONS row with TX_REF) exists,
 *    the local commit actually happened (crash between local commit and
 *    the status flip) -> mark COMPLETED.
 *  - otherwise roll the remote balance changes back to the pre-saga
 *    snapshot (idempotent: updateBalance sets an absolute balance) and
 *    mark ROLLED_BACK. The rolled-back local tx never existed.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class SagaStateRecoveryRunner {

    private final SagaStateService sagaStateService;
    private final TransactionRepository transactionRepository;
    private final AccountServiceClient accountServiceClient;

    @EventListener(ApplicationReadyEvent.class)
    public void recover() {
        List<SagaState> running = sagaStateService.findRunning();
        if (running.isEmpty()) {
            log.info("Saga recovery: no RUNNING saga intents");
            return;
        }
        for (SagaState s : running) {
            boolean localCommitted = transactionRepository.findByReferenceNumber(s.getTxRef()).isPresent();
            if (localCommitted) {
                log.info("Saga recovery: local tx committed for {} (txRef={}) -> mark COMPLETED", s.getSagaId(), s.getTxRef());
                sagaStateService.complete(s.getTxRef());
            } else {
                log.info("Saga recovery: local tx absent for {} (txRef={}) -> roll back remote balance changes", s.getSagaId(), s.getTxRef());
                restore(s.getSourceAccountId(), s.getSourceOriginalBalance());
                restore(s.getDestAccountId(), s.getDestOriginalBalance());
                sagaStateService.rollback(s.getTxRef());
            }
        }
    }

    private void restore(Long accountId, BigDecimal balance) {
        if (accountId == null || balance == null) {
            return;
        }
        try {
            accountServiceClient.updateBalance(accountId, Map.of("balance", balance));
            log.info("Saga recovery: account {} restored to pre-saga balance {}", accountId, balance);
        } catch (Exception e) {
            log.error("Saga recovery: could not restore account {} to {} (error: {})", accountId, balance, e.getMessage());
        }
    }
}
