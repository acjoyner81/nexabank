package com.nexabank.transaction.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * TransactionTemplate for saga-intent persistence: begin() must commit the
 * saga row in its OWN transaction (REQUIRES_NEW) BEFORE the caller's
 * business tx can commit/rollback, otherwise a crash between a remote
 * balance update and the local commit would leave no recoverable saga row.
 *
 * Note: TransactionTemplate defaults to PROPAGATION_REQUIRED, which would
 * make begin()/rollback() join the caller's transaction. setPropagationBehavior
 * is required to actually suspend the caller (deposit/withdrawal/transfer are
 * @Transactional; their saga rows must be committed independently).
 */
@Configuration
public class TransactionConfig {

    @Bean
    public TransactionTemplate sagaTxTemplate(PlatformTransactionManager ptm) {
        TransactionTemplate template = new TransactionTemplate(ptm);
        template.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        return template;
    }
}
