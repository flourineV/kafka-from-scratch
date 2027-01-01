package io.minikafka.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.minikafka.cluster.BrokerNode;
import io.minikafka.protocol.ByteReader;
import io.minikafka.protocol.RequestHeader;
import io.minikafka.testing.KafkaWire;
import java.nio.ByteBuffer;
import java.util.List;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.MetadataRequestData;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.message.MetadataResponseData.MetadataResponseBroker;
import org.apache.kafka.common.message.MetadataResponseData.MetadataResponseTopic;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.MetadataRequest;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class MetadataHandlerTest {

    private final MetadataHandler handler = new MetadataHandler(new BrokerNode(7, "broker.local", 19092), "test-cluster");

    @ParameterizedTest
    @ValueSource(shorts = {12, 13})
    void describesThisBrokerAsTheOnlyNodeAndController(short version) {
        MetadataResponseData response = send(MetadataRequest.Builder.allTopics().build(version));

        assertEquals(1, response.brokers().size());
        MetadataResponseBroker broker = response.brokers().iterator().next();
        assertEquals(7, broker.nodeId());
        assertEquals("broker.local", broker.host());
        assertEquals(19092, broker.port());
        assertNull(broker.rack());
        assertEquals("test-cluster", response.clusterId());
        assertEquals(7, response.controllerId());
        assertTrue(response.topics().isEmpty());
        assertEquals(Errors.NONE.code(), response.errorCode());
    }

    @ParameterizedTest
    @ValueSource(shorts = {12, 13})
    void reportsRequestedTopicsAsUnknown(short version) {
        MetadataResponseData response = send(new MetadataRequest.Builder(List.of("orders", "payments"), true).build(version));

        assertEquals(2, response.topics().size());
        for (String name : List.of("orders", "payments")) {
            MetadataResponseTopic topic = response.topics().find(name);
            assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION.code(), topic.errorCode());
            assertEquals(Uuid.ZERO_UUID, topic.topicId());
            assertTrue(topic.partitions().isEmpty());
        }
    }

    @ParameterizedTest
    @ValueSource(shorts = {12, 13})
    void reportsTopicIdLookupAsUnknownTopicId(short version) {
        Uuid topicId = Uuid.randomUuid();
        MetadataRequestData data = new MetadataRequestData().setAllowAutoTopicCreation(false);
        data.topics().add(new MetadataRequestData.MetadataRequestTopic().setTopicId(topicId).setName(null));

        MetadataResponseData response = send(new MetadataRequest(data, version));

        MetadataResponseTopic topic = response.topics().iterator().next();
        assertEquals(Errors.UNKNOWN_TOPIC_ID.code(), topic.errorCode());
        assertNull(topic.name());
        assertEquals(topicId, topic.topicId());
    }

    private MetadataResponseData send(MetadataRequest request) {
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
