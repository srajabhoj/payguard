package com.payguard.common.transaction;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

public class TransactionTest {

    private Transaction.TransactionBuilder getBaseTransactionBuilder() {
        return Transaction.builder()
                .id(UUID.randomUUID())
                .accountId("account-1")
                .amount(new BigDecimal("100.00"))
                .currency("USD")
                .merchantId("merchant-1")
                .mcc("1234")
                .channel(Channel.POS)
                .geo(GeoPoint.builder().lat(12.34).lon(56.78).build())
                .timestamp(Instant.now());
    }

    @Test
    public void identicalFieldValues_areEqualAndHaveSameHashCode() {
        Transaction.TransactionBuilder builder = getBaseTransactionBuilder();

        Transaction first = builder.build();
        Transaction second = builder.build();

        assertThat(first).isEqualTo(second);
        assertThat(first.hashCode()).isEqualTo(second.hashCode());
    }
}
