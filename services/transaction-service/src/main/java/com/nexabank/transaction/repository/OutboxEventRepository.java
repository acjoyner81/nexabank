package com.nexabank.transaction.repository;

import com.nexabank.transaction.model.OutboxEvent;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, String> {

    /** Pending rows in FIFO order, polled by OutboxRelay. */
    List<OutboxEvent> findByPublishedAtIsNullOrderByCreatedAtAsc();

    long countByPublishedAtIsNull();
}
