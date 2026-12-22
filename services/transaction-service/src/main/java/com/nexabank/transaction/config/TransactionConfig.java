package com.nexabank.transaction.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * TransactionTemplate for saga-intent persistence: begin() must commit the
 * saga row in its OWN transaction (REQUIRES_NEW default) BEFORE the caller's
 * business tx can commit/rollback, otherwise a crash between a remote
 * balance update and the local commit would leave no recoverable saga row.
 */
@Configuration
public class TransactionConfig {

    @Bean
    public TransactionTemplate sagaTxTemplate(PlatformTransactionManager ptm) {
        return new TransactionTemplate(ptm);
    }
}
