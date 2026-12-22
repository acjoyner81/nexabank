package com.nexabank.transaction.service;

import com.nexabank.transaction.client.AccountServiceClient;
import com.nexabank.transaction.model.SagaState;
import com.nexabank.transaction.model.SagaStatus;
import com.nexabank.transaction.model.Transaction;
import com.nexabank.transaction.repository.TransactionRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class SagaStateRecoveryRunnerTest {

    @Mock private SagaStateService sagaStateService;
    @Mock private TransactionRepository transactionRepository;
    @Mock private AccountServiceClient accountServiceClient;

    private SagaStateRecoveryRunner runner;

    @BeforeEach
    void setUp() {
        runner = new SagaStateRecoveryRunner(sagaStateService, transactionRepository, accountServiceClient);
    }

    private SagaState runningSaga(String txRef) {
        return SagaState.builder()
                .sagaId("saga-1")
                .txRef(txRef)
                .status(SagaStatus.RUNNING)
                .sourceAccountId(1L)
                .sourceOriginalBalance(new BigDecimal("1000.00"))
                .destAccountId(2L)
                .destOriginalBalance(new BigDecimal("500.00"))
                .build();
    }

    @Test
    void runningSagaWithoutLocalTx_rollsBackRemoteAndMarksRolledBack() {
        SagaState s = runningSaga("ref-1");
        when(sagaStateService.findRunning()).thenReturn(List.of(s));
        when(transactionRepository.findByReferenceNumber("ref-1")).thenReturn(Optional.empty());

        runner.recover();

        // Both account snapshots restored (absolute set) to pre-saga balances
        verify(accountServiceClient).updateBalance(eq(1L), argThat(m -> ((BigDecimal) m.get("balance")).compareTo(new BigDecimal("1000.00")) == 0));
        verify(accountServiceClient).updateBalance(eq(2L), argThat(m -> ((BigDecimal) m.get("balance")).compareTo(new BigDecimal("500.00")) == 0));
        verify(sagaStateService).rollback("ref-1");
        verify(sagaStateService, never()).complete(anyString());
    }

    @Test
    void runningSagaWithLocalTx_marksCompleted() {
        SagaState s = runningSaga("ref-1");
        when(sagaStateService.findRunning()).thenReturn(List.of(s));
        when(transactionRepository.findByReferenceNumber("ref-1"))
                .thenReturn(Optional.of(Transaction.builder().referenceNumber("ref-1").build()));

        runner.recover();

        verify(accountServiceClient, never()).updateBalance(any(), any());
        verify(sagaStateService).complete("ref-1");
        verify(sagaStateService, never()).rollback(anyString());
    }

    @Test
    void noRunningSagas_isNoop() {
        when(sagaStateService.findRunning()).thenReturn(List.of());

        runner.recover();

        verify(transactionRepository, never()).findByReferenceNumber(anyString());
    }

    @Test
    void nullSnapshots_skipRestore() {
        SagaState s = SagaState.builder()
                .sagaId("saga-2")
                .txRef("ref-2")
                .status(SagaStatus.RUNNING)
                .build();
        when(sagaStateService.findRunning()).thenReturn(List.of(s));
        when(transactionRepository.findByReferenceNumber("ref-2")).thenReturn(Optional.empty());

        runner.recover();

        verify(accountServiceClient, never()).updateBalance(any(), any());
        verify(sagaStateService).rollback("ref-2");
    }
}
