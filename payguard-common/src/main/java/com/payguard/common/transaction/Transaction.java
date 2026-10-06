package com.payguard.common.transaction;

import lombok.Builder;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * A single card/UPI transaction event, produced to the {@code transactions} topic
 * keyed by {@code accountId}.
 */
@Builder
public record Transaction(
        UUID id,
        String accountId,
        BigDecimal amount,
        String currency,
        String merchantId,
        String mcc,
        Channel channel,
        GeoPoint geo,
        Instant timestamp
) {
}
