package io.minikafka.cluster;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

public final class TopicRegistry {

    private static final int INITIAL_LEADER_EPOCH = 0;

    private final int localNodeId;
    private final ConcurrentMap<String, Topic> topicsByName = new ConcurrentHashMap<>();
    private final ConcurrentMap<UUID, Topic> topicsById = new ConcurrentHashMap<>();

    public TopicRegistry(int localNodeId) {
        this.localNodeId = localNodeId;
    }

    public int brokerCount() {
        return 1;
    }

    public Optional<Topic> create(String name, int numPartitions) {
        if (numPartitions <= 0) {
            throw new IllegalArgumentException("numPartitions must be > 0, got " + numPartitions);
        }
        List<Integer> replicas = List.of(localNodeId);
        List<Partition> partitions = new ArrayList<>(numPartitions);
        for (int index = 0; index < numPartitions; index++) {
            partitions.add(new Partition(index, localNodeId, INITIAL_LEADER_EPOCH, replicas, replicas));
        }
        Topic topic = new Topic(name, UUID.randomUUID(), partitions);

        if (topicsByName.putIfAbsent(name, topic) != null) {
            return Optional.empty();
        }
        topicsById.put(topic.id(), topic);
        return Optional.of(topic);
    }

    public Optional<Topic> find(String name) {
        return Optional.ofNullable(topicsByName.get(name));
    }

    public Optional<Topic> find(UUID id) {
        return Optional.ofNullable(topicsById.get(id));
    }

    public List<Topic> all() {
        return topicsByName.values().stream()
                .sorted(Comparator.comparing(Topic::name))
                .toList();
    }
}
