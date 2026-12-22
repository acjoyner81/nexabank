package com.nexabank.transaction.config;

import org.junit.jupiter.api.Test;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

class TransactionConfigTest {

    @Test
    void sagaTxTemplate_usesRequiresNewPropagation() {
        TransactionTemplate template = new TransactionConfig().sagaTxTemplate(mock(PlatformTransactionManager.class));
        assertThat(template.getPropagationBehavior())
                .isEqualTo(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }
}
