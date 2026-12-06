package com.orderflow.inventory;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class UtcLogTimestampsTest {

    @Test
    void offsetTimestampsBecomeUtcWithMillis() {
        assertThat(UtcLogTimestamps.toUtc("2026-12-06T21:38:33.8427759+02:00")).isEqualTo("2026-12-06T19:38:33.842Z");
        assertThat(UtcLogTimestamps.toUtc("2026-12-06T19:38:33Z")).isEqualTo("2026-12-06T19:38:33.000Z");
    }

    @Test
    void anythingElseIsKeptAsIs() {
        assertThat(UtcLogTimestamps.toUtc("not a time")).isEqualTo("not a time");
        assertThat(UtcLogTimestamps.toUtc(null)).isNull();
    }
}
