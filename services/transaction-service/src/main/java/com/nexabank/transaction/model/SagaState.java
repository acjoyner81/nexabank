package com.nexabank.transaction.model;

import jakarta.persistence.*;
import lombok.*;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Saga intent — persisted before any remote (Feign) balance update.
 * SOURCE_* / DEST_* hold the pre-saga balance snapshot used by the
 * startup recovery job to roll remote changes back.
 */
@Entity
@Table(name = "TX_SAGA_STATES")
@Getter @Setter @NoArgsConstructor @AllArgsConstructor @Builder
public class SagaState {

    @Id
    @Column(name = "SAGA_ID", nullable = false, length = 36)
    private String sagaId;

    @Column(name = "TX_REF", nullable = false, length = 36)
    private String txRef;

    @Enumerated(EnumType.STRING)
    @Column(name = "STATUS", nullable = false, length = 20)
    private SagaStatus status;

    @Column(name = "SOURCE_ACCOUNT_ID")
    private Long sourceAccountId;

    @Column(name = "SOURCE_ORIGINAL_BALANCE", precision = 19, scale = 4)
    private BigDecimal sourceOriginalBalance;

    @Column(name = "DEST_ACCOUNT_ID")
    private Long destAccountId;

    @Column(name = "DEST_ORIGINAL_BALANCE", precision = 19, scale = 4)
    private BigDecimal destOriginalBalance;

    @Column(name = "CREATED_AT", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "UPDATED_AT", nullable = false)
    private Instant updatedAt;

    @PrePersist
    protected void onCreate() {
        if (createdAt == null) createdAt = Instant.now();
        updatedAt = Instant.now();
    }
}
