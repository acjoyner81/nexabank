package com.nexabank.loan.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class EligibilityResult {
    private String decision;   // ELIGIBLE, INELIGIBLE, REVIEW
    private String reason;
    private String strategyUsed;  // AI or RULE_BASED
}
