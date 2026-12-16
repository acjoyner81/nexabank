package com.nexabank.transaction.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.nexabank.transaction.event.TransactionCompletedEvent;
import com.nexabank.transaction.model.OutboxEvent;
import com.nexabank.transaction.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Polling publisher (ADR-002 Step 2). Runs on a schedule, publishes each
 * pending outbox row to Kafka AND ActiveMQ, and stamps publishedAt only
 * after BOTH succeed — giving at-least-once delivery. On any failure it
 * increments attempts, records lastError, and leaves the row pending so the
 * next poll retries (consumers dedupe on referenceNumber / CORRELATION_ID).
 *
 * Lab simplification: the poll+publish+stamp run in one @Transactional.
 * Production hardening: claim rows (SELECT ... FOR UPDATE SKIP LOCKED),
 * publish outside the DB tx, then stamp — avoids holding a tx across network I/O.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class OutboxRelay {

    static final String TOPIC = "nexabank.transaction.completed";
    private static final int BATCH_SIZE = 50;

    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final MqDispatchService mqDispatchService;
    private final ObjectMapper objectMapper;

    @Scheduled(fixedDelayString = "${outbox.relay.delay-ms:1000}")
    @Transactional
    public void publishPending() {
        List<OutboxEvent> pending = outboxEventRepository.findByPublishedAtIsNullOrderByCreatedAtAsc()
                .stream().limit(BATCH_SIZE).toList();
        if (pending.isEmpty()) return;

        for (OutboxEvent row : pending) {
            try {
                TransactionCompletedEvent event =
                        objectMapper.readValue(row.getPayload(), TransactionCompletedEvent.class);
                var future = kafkaTemplate.send(TOPIC, row.getAggregateId(), event);
                if (future != null) {
                    // Wait for broker ack: don't stamp published on a failed send.
                    future.get(5, TimeUnit.SECONDS);
                }
                mqDispatchService.dispatchOrThrow(event);
                row.setPublishedAt(Instant.now());
                row.setLastError(null);
                outboxEventRepository.save(row);
                log.info("Outbox relay: published {} for transaction {}",
                        row.getEventType(), row.getAggregateId());
            } catch (Exception e) {
                row.setAttempts(row.getAttempts() + 1);
                String msg = e.getMessage() != null ? e.getMessage() : e.toString();
                row.setLastError(msg.length() > 1000 ? msg.substring(0, 1000) : msg);
                outboxEventRepository.save(row);
                log.error("Outbox relay: failed {} for {} (attempt {}): {}",
                        row.getId(), row.getAggregateId(), row.getAttempts(), msg);
                // Continue with the rest of the batch; this row retries next poll.
            }
        }
    }
}
