package io.minikafka.cluster;

import java.util.List;

public record Partition(int index, int leaderId, int leaderEpoch, List<Integer> replicas, List<Integer> isr) {

    public Partition {
        replicas = List.copyOf(replicas);
        isr = List.copyOf(isr);
    }
}
