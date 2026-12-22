-- =============================================================================
-- NexaBank Transaction Service — Flyway Migration V4 (saga crash-recovery)
-- One row per saga intent, written in its OWN committed transaction BEFORE
-- any remote (Feign) balance update is attempted.
--
-- Recovery contract (SagaStateRecoveryRunner, runs at startup):
--   - status RUNNING + no TRANSACTIONS row for TX_REF
--       -> the local @Transactional never committed (crash between a remote
--          balance update and the local commit, or an aborted saga).
--          Remote balance changes must be rolled back to the snapshot.
--   - status RUNNING + TRANSACTIONS row for TX_REF present
--       -> the local commit actually happened (crash between local commit
--          and the saga status flip); mark the saga COMPLETED.
--   - status COMPLETED / ROLLED_BACK -> nothing to do.
-- =============================================================================

CREATE TABLE IF NOT EXISTS TX_SAGA_STATES (
    SAGA_ID            VARCHAR(36) PRIMARY KEY,
    TX_REF             VARCHAR(36) NOT NULL,
    STATUS             VARCHAR(20) NOT NULL DEFAULT 'RUNNING',
    SOURCE_ACCOUNT_ID BIGINT,
    SOURCE_ORIGINAL_BALANCE DECIMAL(19,4),
    DEST_ACCOUNT_ID   BIGINT,
    DEST_ORIGINAL_BALANCE DECIMAL(19,4),
    CREATED_AT         TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UPDATED_AT         TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
