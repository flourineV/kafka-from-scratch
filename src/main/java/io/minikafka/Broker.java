package io.minikafka;

import io.minikafka.api.CreateTopicsHandler;
import io.minikafka.api.MetadataHandler;
import io.minikafka.api.RequestDispatcher;
import io.minikafka.cluster.BrokerNode;
import io.minikafka.cluster.TopicRegistry;
import io.minikafka.network.KafkaServer;
import java.io.IOException;

public final class Broker implements AutoCloseable {

    private final KafkaServer server;
    private final BrokerNode self;
    private final TopicRegistry topics;
    private final RequestDispatcher dispatcher;

    public Broker(ServerConfig config) throws IOException {
        server = new KafkaServer(config.port());
        self = new BrokerNode(config.nodeId(), config.advertisedHost(), server.port());
        topics = new TopicRegistry(self.id());
        dispatcher = new RequestDispatcher(
                new MetadataHandler(self, config.clusterId(), topics,
                        config.autoCreateTopicsEnable(), config.numPartitions()),
                new CreateTopicsHandler(topics, config.numPartitions()));
    }

    public BrokerNode self() {
        return self;
    }

    public TopicRegistry topics() {
        return topics;
    }

    public void serve() throws IOException {
        server.serve(dispatcher);
    }

    @Override
    public void close() {
        server.close();
    }
}
