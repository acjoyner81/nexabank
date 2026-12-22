package com.nexabank.transaction.repository;

import com.nexabank.transaction.model.SagaState;
import com.nexabank.transaction.model.SagaStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;

@Repository
public interface SagaStateRepository extends JpaRepository<SagaState, String> {

    List<SagaState> findByStatus(SagaStatus status);

    Optional<SagaState> findByTxRef(String txRef);
}
