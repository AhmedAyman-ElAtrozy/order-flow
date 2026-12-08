package com.orderflow.inventory.messaging;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

/**
 * D-72 and D-78: the retry-counting tests start only when the consumer group is stable. These cases
 * pin the check itself, pure (no Kafka), including the exact state the CI logs showed just before
 * the flaky rebalance: one consumer owning all three partitions while the other two had not joined.
 */
class StableGroupCheckTest {

    static final String T = "test.orders";

    @Test
    void oneConsumerOwningAllThreePartitionsIsNotStable() {
        // CI, 02:51:30.72: the first consumer got partitions 0, 1 and 2; the others joined 3.5 s later.
        var firstJoinOnly = Map.of("consumer-0", List.of(new TopicPartition(T, 0), new TopicPartition(T, 1), new TopicPartition(T, 2)));
        assertThat(KafkaTestSupport.oneConsumerPerPartition(firstJoinOnly, 3)).isFalse();
    }

    @Test
    void twoOfThreeConsumersIsNotStable() {
        var twoJoined = Map.of(
                "consumer-0", List.of(new TopicPartition(T, 0), new TopicPartition(T, 1)),
                "consumer-1", List.of(new TopicPartition(T, 2)));
        assertThat(KafkaTestSupport.oneConsumerPerPartition(twoJoined, 3)).isFalse();
    }

    @Test
    void aConsumerWithNoPartitionYetIsNotStable() {
        var midRebalance = Map.of(
                "consumer-0", List.of(new TopicPartition(T, 0), new TopicPartition(T, 1)),
                "consumer-1", List.of(new TopicPartition(T, 2)),
                "consumer-2", List.<TopicPartition>of());
        assertThat(KafkaTestSupport.oneConsumerPerPartition(midRebalance, 3)).isFalse();
    }

    @Test
    void noAssignmentsYetIsNotStable() {
        assertThat(KafkaTestSupport.oneConsumerPerPartition(null, 3)).isFalse();
        assertThat(KafkaTestSupport.oneConsumerPerPartition(Map.of(), 3)).isFalse();
    }

    @Test
    void threeConsumersWithOnePartitionEachIsStable() {
        var stable = Map.of(
                "consumer-0", List.of(new TopicPartition(T, 0)),
                "consumer-1", List.of(new TopicPartition(T, 1)),
                "consumer-2", List.of(new TopicPartition(T, 2)));
        assertThat(KafkaTestSupport.oneConsumerPerPartition(stable, 3)).isTrue();
    }
}
