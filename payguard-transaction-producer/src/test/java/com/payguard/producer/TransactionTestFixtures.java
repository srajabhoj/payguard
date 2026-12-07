package com.payguard.producer;

import com.payguard.common.transaction.Channel;
import com.payguard.common.transaction.GeoPoint;
import com.payguard.common.transaction.Transaction;

import java.math.BigDecimal;

public final class TransactionTestFixtures {

    private TransactionTestFixtures() {
    }

    public static Transaction.TransactionBuilder baseTransactionBuilder() {
        return Transaction.builder()
                .geo(GeoPoint.builder()
                        .lat(12.34)
                        .lon(56.78)
                        .build())
                .mcc("1234")
                .merchantId("merchant-1")
                .accountId("account-1")
                .amount(new BigDecimal("100.00"))
                .currency("USD")
                .channel(Channel.POS);
    }
}
