package com.nexabank.transaction.service;

import com.nexabank.transaction.event.TransactionCompletedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jms.core.JmsTemplate;
import org.springframework.stereotype.Service;

/**
 * MQ Dispatch Service — sends transaction events to ActiveMQ.
 *
 * WHY both Kafka AND ActiveMQ?
 * - Kafka: high-throughput event streaming, replay-capable, for analytics/audit
 * - ActiveMQ (MQ): guaranteed point-to-point delivery, acknowledgement-based,
 *   traditional banking systems often require MQ for core payment flows
 *
 * This mirrors IBM MQ usage in real banking environments (NDM/MQ integration).
 * ActiveMQ Artemis is used here as an open-source equivalent to IBM MQ.
 *
 * See docs/learning/04-activemq-mq-messaging.md
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class MqDispatchService {

    private final JmsTemplate jmsTemplate;

    @Value("${activemq.queue.transaction-events:nexabank.transaction.events}")
    private String transactionEventsQueue;

    public void dispatch(TransactionCompletedEvent event) {
        try {
            dispatchOrThrow(event);
        } catch (Exception e) {
            // Legacy fire-and-forget path: MQ failure must NOT roll back the DB
            // transaction. The OutboxRelay uses dispatchOrThrow() instead so a
            // failed MQ send leaves the outbox row pending for retry.
            log.error("MQ dispatch failed for transaction {}: {}",
                    event.referenceNumber(), e.getMessage());
        }
    }

    /** Throwing variant for the OutboxRelay (at-least-once: retry until sent). */
    public void dispatchOrThrow(TransactionCompletedEvent event) {
        jmsTemplate.convertAndSend(transactionEventsQueue, event);
        log.info("MQ: dispatched transaction {} to queue {}",
                event.referenceNumber(), transactionEventsQueue);
    }
}
