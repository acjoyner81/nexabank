package com.nexabank.transaction.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.nexabank.transaction.event.TransactionCompletedEvent;
import com.nexabank.transaction.model.OutboxEvent;
import com.nexabank.transaction.model.TransactionStatus;
import com.nexabank.transaction.model.TransactionType;
import com.nexabank.transaction.repository.OutboxEventRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class OutboxRelayTest {

    @Mock private OutboxEventRepository outboxEventRepository;
    @Mock private KafkaTemplate<String, Object> kafkaTemplate;
    @Mock private MqDispatchService mqDispatchService;

    private OutboxRelay relay;
    private OutboxEvent pendingRow;

    @BeforeEach
    void setUp() throws Exception {
        ObjectMapper mapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        relay = new OutboxRelay(outboxEventRepository, kafkaTemplate, mqDispatchService, mapper);

        TransactionCompletedEvent event = new TransactionCompletedEvent(
                1L, "ref-123", 1L, 2L, new BigDecimal("300.00"), "USD",
                TransactionType.TRANSFER, TransactionStatus.COMPLETED,
                "alice@nexabank.com", Instant.now());
        pendingRow = OutboxEvent.builder()
                .id("ob-1").aggregateType("Transaction").aggregateId("ref-123")
                .eventType("TransactionCompletedEvent")
                .payload(mapper.writeValueAsString(event))
                .attempts(0).build();
        // createdAt is set by @PrePersist in JPA; set manually for the unit test
        pendingRow.setCreatedAt(Instant.now());
    }

    @Test
    void publishPending_sendsToKafkaAndMqThenStampsPublishedAt() {
        when(outboxEventRepository.findByPublishedAtIsNullOrderByCreatedAtAsc())
                .thenReturn(List.of(pendingRow));
        when(kafkaTemplate.send(eq("nexabank.transaction.completed"), eq("ref-123"), any()))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        relay.publishPending();

        verify(mqDispatchService).dispatchOrThrow(any(TransactionCompletedEvent.class));
        assertThat(pendingRow.getPublishedAt()).isNotNull();
        assertThat(pendingRow.getAttempts()).isZero();
        verify(outboxEventRepository).save(pendingRow);
    }

    @Test
    void publishPending_mqFailure_leavesRowPendingAndIncrementsAttempts() {
        when(outboxEventRepository.findByPublishedAtIsNullOrderByCreatedAtAsc())
                .thenReturn(List.of(pendingRow));
        when(kafkaTemplate.send(eq("nexabank.transaction.completed"), eq("ref-123"), any()))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));
        doThrow(new RuntimeException("ActiveMQ unavailable"))
                .when(mqDispatchService).dispatchOrThrow(any(TransactionCompletedEvent.class));

        relay.publishPending();

        assertThat(pendingRow.getPublishedAt()).isNull();   // retried next poll (at-least-once)
        assertThat(pendingRow.getAttempts()).isEqualTo(1);
        assertThat(pendingRow.getLastError()).contains("ActiveMQ unavailable");
    }

    @Test
    void publishPending_nothingPending_isNoOp() {
        when(outboxEventRepository.findByPublishedAtIsNullOrderByCreatedAtAsc())
                .thenReturn(List.of());

        relay.publishPending();

        verifyNoInteractions(kafkaTemplate, mqDispatchService);
    }
}
