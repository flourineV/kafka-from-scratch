package io.minikafka.cluster;

public record BrokerNode(int id, String host, int port) {
}
