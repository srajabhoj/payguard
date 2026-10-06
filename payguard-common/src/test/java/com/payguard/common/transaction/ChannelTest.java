package com.payguard.common.transaction;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

public class ChannelTest {

    @Test
    public void values_areExactlyPosAtmUpiOnline() {
        assertThat(Channel.values())
                .containsExactly(Channel.POS, Channel.ATM, Channel.UPI, Channel.ONLINE);
    }
}
