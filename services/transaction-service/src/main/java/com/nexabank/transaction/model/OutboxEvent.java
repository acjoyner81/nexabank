package com.nexabank.transaction.model;

import jakarta.persistence.*;
import lombok.*;

import java.time.Instant;
import java.util.UUID;

/**
 * Transactional Outbox row (ADR-002).
 *
 * Written in the SAME local @Transactional as the TRANSACTIONS + LEDGER_ENTRIES
 * rows, so either both commit or both roll back — no ghost events (publish
 * before commit) and no lost events (crash after commit, before publish).
 * The OutboxRelay publishes pending rows to Kafka + ActiveMQ (at-least-once)
 * and stamps publishedAt only after both succeed. Consumers dedupe on
 * aggregateId (= TRANSACTIONS.REFERENCE_NUMBER, the idempotency key).
 */
@Entity
@Table(name = "OUTBOX_EVENTS", uniqueConstraints = {
    @UniqueConstraint(name = "UQ_OUTBOX_AGGREGATE_EVENT", columnNames = {"AGGREGATE_ID", "EVENT_TYPE"})
}, indexes = {
    @Index(name = "IDX_OUTBOX_UNPUBLISHED", columnList = "PUBLISHED_AT")
})
@Getter @Setter @NoArgsConstructor @AllArgsConstructor @Builder
public class OutboxEvent {

    @Id
    @Column(length = 36, updatable = false)
    private String id;

    @Column(name = "AGGREGATE_TYPE", nullable = false, length = 100)
    private String aggregateType;   // e.g. "Transaction"

    @Column(name = "AGGREGATE_ID", nullable = false, length = 255)
    private String aggregateId;     // referenceNumber — idempotency key

    @Column(name = "EVENT_TYPE", nullable = false, length = 100)
    private String eventType;       // e.g. "TransactionCompletedEvent"

    @Column(nullable = false, columnDefinition = "TEXT")
    private String payload;         // JSON TransactionCompletedEvent

    @Column(name = "CREATED_AT", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "PUBLISHED_AT")
    private Instant publishedAt;    // null = pending

    @Column(nullable = false)
    @Builder.Default
    private int attempts = 0;

    @Column(name = "LAST_ERROR", length = 1000)
    private String lastError;

    @PrePersist
    protected void onCreate() {
        if (id == null) id = UUID.randomUUID().toString();
        if (createdAt == null) createdAt = Instant.now();
    }
}
