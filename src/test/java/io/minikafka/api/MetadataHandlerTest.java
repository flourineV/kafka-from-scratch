package io.minikafka.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.minikafka.cluster.BrokerNode;
import io.minikafka.cluster.Topic;
import io.minikafka.cluster.TopicRegistry;
import io.minikafka.protocol.ByteReader;
import io.minikafka.protocol.RequestHeader;
import io.minikafka.testing.KafkaWire;
import java.nio.ByteBuffer;
import java.util.List;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.MetadataRequestData;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.message.MetadataResponseData.MetadataResponseBroker;
import org.apache.kafka.common.message.MetadataResponseData.MetadataResponsePartition;
import org.apache.kafka.common.message.MetadataResponseData.MetadataResponseTopic;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.MetadataRequest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class MetadataHandlerTest {

    private static final short LATEST = 13;
    private static final int NODE_ID = 7;
    private static final int DEFAULT_PARTITIONS = 2;

    private final TopicRegistry registry = new TopicRegistry(NODE_ID);

    @ParameterizedTest
    @ValueSource(shorts = {12, 13})
    void describesThisBrokerAsTheOnlyNodeAndController(short version) {
        MetadataResponseData response = send(handler(true), MetadataRequest.Builder.allTopics().build(version));

        assertEquals(1, response.brokers().size());
        MetadataResponseBroker broker = response.brokers().iterator().next();
        assertEquals(NODE_ID, broker.nodeId());
        assertEquals("broker.local", broker.host());
        assertEquals(19092, broker.port());
        assertNull(broker.rack());
        assertEquals("test-cluster", response.clusterId());
        assertEquals(NODE_ID, response.controllerId());
        assertTrue(response.topics().isEmpty());
        assertEquals(Errors.NONE.code(), response.errorCode());
    }

    @ParameterizedTest
    @ValueSource(shorts = {12, 13})
    void describesExistingTopicWithPartitions(short version) {
        Topic created = registry.create("orders", 3).orElseThrow();

        MetadataResponseData response = send(handler(true), new MetadataRequest.Builder(List.of("orders"), false).build(version));

        MetadataResponseTopic topic = response.topics().find("orders");
        assertEquals(Errors.NONE.code(), topic.errorCode());
        assertEquals(created.id().getMostSignificantBits(), topic.topicId().getMostSignificantBits());
        assertEquals(created.id().getLeastSignificantBits(), topic.topicId().getLeastSignificantBits());
        assertEquals(3, topic.partitions().size());
        for (MetadataResponsePartition partition : topic.partitions()) {
            assertEquals(Errors.NONE.code(), partition.errorCode());
            assertEquals(NODE_ID, partition.leaderId());
            assertEquals(0, partition.leaderEpoch());
            assertEquals(List.of(NODE_ID), partition.replicaNodes());
            assertEquals(List.of(NODE_ID), partition.isrNodes());
            assertTrue(partition.offlineReplicas().isEmpty());
        }
    }

    @Test
    void allTopicsListsEveryTopic() {
        registry.create("orders", 1);
        registry.create("payments", 1);

        MetadataResponseData response = send(handler(true), MetadataRequest.Builder.allTopics().build(LATEST));

        assertEquals(2, response.topics().size());
        assertEquals(Errors.NONE.code(), response.topics().find("payments").errorCode());
    }

    @Test
    void reportsUnknownTopicWhenClientDoesNotAllowAutoCreation() {
        MetadataResponseData response = send(handler(true), new MetadataRequest.Builder(List.of("orders"), false).build(LATEST));

        MetadataResponseTopic topic = response.topics().find("orders");
        assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION.code(), topic.errorCode());
        assertEquals(Uuid.ZERO_UUID, topic.topicId());
        assertTrue(registry.find("orders").isEmpty());
    }

    @Test
    void reportsUnknownTopicWhenBrokerDisablesAutoCreation() {
        MetadataResponseData response = send(handler(false), new MetadataRequest.Builder(List.of("orders"), true).build(LATEST));

        assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION.code(), response.topics().find("orders").errorCode());
        assertTrue(registry.find("orders").isEmpty());
    }

    @Test
    void autoCreatesTopicWhenBothSidesAllowIt() {
        MetadataResponseData response = send(handler(true), new MetadataRequest.Builder(List.of("orders"), true).build(LATEST));

        MetadataResponseTopic topic = response.topics().find("orders");
        assertEquals(Errors.NONE.code(), topic.errorCode());
        assertEquals(DEFAULT_PARTITIONS, topic.partitions().size());
        assertEquals(DEFAULT_PARTITIONS, registry.find("orders").orElseThrow().partitions().size());
    }

    @Test
    void doesNotAutoCreateIllegalTopicName() {
        MetadataResponseData response = send(handler(true), new MetadataRequest.Builder(List.of("bad name"), true).build(LATEST));

        assertEquals(Errors.INVALID_TOPIC_EXCEPTION.code(), response.topics().find("bad name").errorCode());
        assertTrue(registry.find("bad name").isEmpty());
    }

    @Test
    void findsTopicById() {
        Topic created = registry.create("orders", 1).orElseThrow();
        Uuid id = new Uuid(created.id().getMostSignificantBits(), created.id().getLeastSignificantBits());

        MetadataResponseTopic topic = send(handler(true), byId(id)).topics().iterator().next();

        assertEquals(Errors.NONE.code(), topic.errorCode());
        assertEquals("orders", topic.name());
    }

    @Test
    void reportsUnknownTopicId() {
        Uuid id = Uuid.randomUuid();

        MetadataResponseTopic topic = send(handler(true), byId(id)).topics().iterator().next();

        assertEquals(Errors.UNKNOWN_TOPIC_ID.code(), topic.errorCode());
        assertNull(topic.name());
        assertEquals(id, topic.topicId());
    }

    private MetadataHandler handler(boolean autoCreateTopics) {
        return new MetadataHandler(new BrokerNode(NODE_ID, "broker.local", 19092), "test-cluster",
                registry, autoCreateTopics, DEFAULT_PARTITIONS);
    }

    private static MetadataRequest byId(Uuid id) {
        MetadataRequestData data = new MetadataRequestData().setAllowAutoTopicCreation(false);
        data.topics().add(new MetadataRequestData.MetadataRequestTopic().setTopicId(id).setName(null));
        return new MetadataRequest(data, LATEST);
    }

    private static MetadataResponseData send(MetadataHandler handler, MetadataRequest request) {
        ByteReader reader = new ByteReader(KafkaWire.serialize(request, 1));
        RequestHeader header = RequestHeader.parse(reader);

        byte[] body = handler.handle(header.apiVersion(), reader);
        assertEquals(0, reader.remaining(), "request body must be fully consumed");

        ByteBuffer buffer = ByteBuffer.wrap(body);
        MetadataResponseData response = new MetadataResponseData(new ByteBufferAccessor(buffer), request.version());
        assertEquals(0, buffer.remaining(), "response must be fully consumed");
        return response;
    }
}
