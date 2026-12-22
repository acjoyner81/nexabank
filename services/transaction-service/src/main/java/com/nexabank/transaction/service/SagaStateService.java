package com.nexabank.transaction.service;

import com.nexabank.transaction.model.SagaState;
import com.nexabank.transaction.model.SagaStatus;
import com.nexabank.transaction.repository.SagaStateRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

/**
 * Durable saga intent (TX_SAGA_STATES).
 *
 * begin() persists the saga row in its own committed transaction (REQUIRES_NEW)
 * so it is visible before any remote balance update. complete() joins the
 * caller's transaction when one is active (default REQUIRED) so the status
 * flip commits atomically with the local transaction. rollback() forces its
 * own transaction (the caller is rolling back anyway).
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class SagaStateService {

    private final SagaStateRepository sagaStateRepository;
    private final TransactionTemplate sagaTxTemplate;

    public SagaState begin(String txRef, Long sourceAccountId, BigDecimal sourceOriginal,
                           Long destAccountId, BigDecimal destOriginal) {
        SagaState s = SagaState.builder()
                .sagaId(UUID.randomUUID().toString())
                .txRef(txRef)
                .status(SagaStatus.RUNNING)
                .sourceAccountId(sourceAccountId)
                .sourceOriginalBalance(sourceOriginal)
                .destAccountId(destAccountId)
                .destOriginalBalance(destOriginal)
                .build();
        return sagaTxTemplate.execute(status -> sagaStateRepository.save(s));
    }

    /** Join the caller's tx (if any) so the flip commits atomically with the local tx. */
    public void complete(String txRef) {
        sagaStateRepository.findByTxRef(txRef).ifPresent(s -> {
            s.setStatus(SagaStatus.COMPLETED);
            sagaStateRepository.save(s);
        });
    }

    /** Force its own tx: the caller is rolling back, so this must commit anyway. */
    public void rollback(String txRef) {
        sagaTxTemplate.execute(status -> {
            SagaState s = sagaStateRepository.findByTxRef(txRef)
                    .orElseThrow(() -> new IllegalStateException("saga not found: " + txRef));
            s.setStatus(SagaStatus.ROLLED_BACK);
            return sagaStateRepository.save(s);
        });
    }

    public List<SagaState> findRunning() {
        return sagaStateRepository.findByStatus(SagaStatus.RUNNING);
    }
}
