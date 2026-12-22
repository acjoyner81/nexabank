package com.nexabank.transaction.service;

import com.nexabank.transaction.model.SagaState;
import com.nexabank.transaction.model.SagaStatus;
import com.nexabank.transaction.repository.SagaStateRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class SagaStateServiceTest {

    @Mock private SagaStateRepository sagaStateRepository;
    @Mock private TransactionTemplate sagaTxTemplate;

    private SagaStateService service;

    @org.junit.jupiter.api.BeforeEach
    void setUp() {
        service = new SagaStateService(sagaStateRepository, sagaTxTemplate);
    }

    @Test
    void begin_persistsRunningSagaInOwnTx() {
        when(sagaTxTemplate.execute(any(TransactionCallback.class))).thenAnswer(inv -> {
            TransactionCallback<SagaState> cb = inv.getArgument(0);
            return cb.doInTransaction(org.mockito.Mockito.mock(org.springframework.transaction.TransactionStatus.class));
        });

        service.begin("t1", 1L, new BigDecimal("10.00"), 2L, new BigDecimal("20.00"));

        ArgumentCaptor<SagaState> captor = ArgumentCaptor.forClass(SagaState.class);
        verify(sagaStateRepository).save(captor.capture());
        assertThat(captor.getValue().getTxRef()).isEqualTo("t1");
        assertThat(captor.getValue().getStatus()).isEqualTo(SagaStatus.RUNNING);
    }

    @Test
    void complete_flipsStatusToCompleted() {
        SagaState s = SagaState.builder().sagaId("s1").txRef("t1")
                .status(SagaStatus.RUNNING).build();
        when(sagaStateRepository.findByTxRef("t1")).thenReturn(Optional.of(s));

        service.complete("t1");

        assertThat(s.getStatus()).isEqualTo(SagaStatus.COMPLETED);
        verify(sagaStateRepository).save(s);
    }

    @Test
    void rollback_usesOwnTx() {
        service.rollback("t1");

        verify(sagaTxTemplate).execute(any(TransactionCallback.class));
    }

    @Test
    void findRunning_delegates() {
        when(sagaStateRepository.findByStatus(SagaStatus.RUNNING)).thenReturn(List.of());

        assertThat(service.findRunning()).isEmpty();
    }
}
