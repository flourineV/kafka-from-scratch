package io.minikafka.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class TopicRegistryTest {

    private final TopicRegistry registry = new TopicRegistry(5);

    @Test
    void createsTopicWithLocalBrokerAsLeaderOfEveryPartition() {
        Topic topic = registry.create("orders", 3).orElseThrow();

        assertEquals("orders", topic.name());
        assertEquals(3, topic.partitions().size());
        assertEquals(1, topic.replicationFactor());
        for (int i = 0; i < 3; i++) {
            Partition partition = topic.partitions().get(i);
            assertEquals(i, partition.index());
            assertEquals(5, partition.leaderId());
            assertEquals(0, partition.leaderEpoch());
            assertEquals(List.of(5), partition.replicas());
            assertEquals(List.of(5), partition.isr());
        }
    }

    @Test
    void refusesToCreateTheSameTopicTwice() {
        Topic first = registry.create("orders", 1).orElseThrow();

        assertTrue(registry.create("orders", 4).isEmpty());
        assertEquals(first, registry.find("orders").orElseThrow());
    }

    @Test
    void findsTopicsByNameAndId() {
        Topic topic = registry.create("orders", 1).orElseThrow();

        assertEquals(topic, registry.find("orders").orElseThrow());
        assertEquals(topic, registry.find(topic.id()).orElseThrow());
        assertTrue(registry.find("missing").isEmpty());
        assertTrue(registry.find(UUID.randomUUID()).isEmpty());
    }

    @Test
    void listsAllTopicsSortedByName() {
        registry.create("payments", 1);
        registry.create("orders", 1);

        assertEquals(List.of("orders", "payments"), registry.all().stream().map(Topic::name).toList());
    }

    @Test
    void givesEveryTopicADifferentId() {
        UUID first = registry.create("a", 1).orElseThrow().id();
        UUID second = registry.create("b", 1).orElseThrow().id();

        assertNotEquals(first, second);
    }

    @Test
    void rejectsNonPositivePartitionCount() {
        assertThrows(IllegalArgumentException.class, () -> registry.create("orders", 0));
    }
}
