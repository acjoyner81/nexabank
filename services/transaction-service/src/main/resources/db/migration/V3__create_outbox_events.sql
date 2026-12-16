-- =============================================================================
-- NexaBank Transaction Service — Flyway Migration V3 (ADR-002: Transactional Outbox)
-- One OUTBOX_EVENTS row = one TransactionCompletedEvent, written in the SAME
-- local transaction as TRANSACTIONS + LEDGER_ENTRIES. Unique (AGGREGATE_ID,
-- EVENT_TYPE) makes enqueue idempotent on the transaction referenceNumber.
-- =============================================================================

CREATE TABLE IF NOT EXISTS OUTBOX_EVENTS (
    ID              VARCHAR(36)     PRIMARY KEY,
    AGGREGATE_TYPE  VARCHAR(100)    NOT NULL,
    AGGREGATE_ID    VARCHAR(255)    NOT NULL,
    EVENT_TYPE      VARCHAR(100)    NOT NULL,
    PAYLOAD         TEXT            NOT NULL,
    CREATED_AT      TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PUBLISHED_AT    TIMESTAMP       NULL,
    ATTEMPTS        INTEGER         NOT NULL DEFAULT 0,
    LAST_ERROR      VARCHAR(1000),

    CONSTRAINT UQ_OUTBOX_AGGREGATE_EVENT UNIQUE (AGGREGATE_ID, EVENT_TYPE)
);

CREATE INDEX IF NOT EXISTS IDX_OUTBOX_UNPUBLISHED ON OUTBOX_EVENTS(PUBLISHED_AT);
CREATE INDEX IF NOT EXISTS IDX_OUTBOX_CREATED     ON OUTBOX_EVENTS(CREATED_AT);
