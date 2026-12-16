package com.nexabank.transaction.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.nexabank.transaction.event.TransactionCompletedEvent;
import com.nexabank.transaction.model.OutboxEvent;
import com.nexabank.transaction.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.UUID;

/**
 * Writes TransactionCompletedEvents to the outbox (ADR-002 Step 1).
 *
 * MUST be called inside the caller's @Transactional business method: the
 * TRANSACTIONS row, LEDGER_ENTRIES rows and this OUTBOX row then commit or
 * roll back atomically. That single property removes both split-brain
 * scenarios from ADR-001 (ghost event / lost event).
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class OutboxService {

    private final OutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;

    public OutboxEvent enqueue(TransactionCompletedEvent event) {
        try {
            OutboxEvent row = outboxEventRepository.save(OutboxEvent.builder()
                    .id(UUID.randomUUID().toString())
                    .aggregateType("Transaction")
                    .aggregateId(event.referenceNumber())
                    .eventType("TransactionCompletedEvent")
                    .payload(objectMapper.writeValueAsString(event))
                    .build());
            log.debug("Outbox: enqueued {} for transaction {}", row.getId(), event.referenceNumber());
            return row;
        } catch (JsonProcessingException e) {
            // Rolling back the business tx is correct here: no partial state.
            throw new IllegalStateException("Failed to serialise outbox event for "
                    + event.referenceNumber(), e);
        }
    }
}
