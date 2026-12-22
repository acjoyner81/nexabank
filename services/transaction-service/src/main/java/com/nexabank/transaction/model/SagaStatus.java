package com.nexabank.transaction.model;

/**
 * Lifecycle of a saga intent (TX_SAGA_STATES row).
 * RUNNING   -> saga started, not yet resolved (crash window)
 * COMPLETED -> local transaction committed; remote updates already applied
 * ROLLED_BACK -> local transaction absent; remote updates rolled back
 */
public enum SagaStatus {
    RUNNING, COMPLETED, ROLLED_BACK
}
