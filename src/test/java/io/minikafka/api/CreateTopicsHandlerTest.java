package io.minikafka.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.minikafka.cluster.TopicRegistry;
import io.minikafka.protocol.ByteReader;
import io.minikafka.protocol.RequestHeader;
import io.minikafka.testing.KafkaWire;
import java.nio.ByteBuffer;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.CreateTopicsRequestData;
import org.apache.kafka.common.message.CreateTopicsRequestData.CreatableTopic;
import org.apache.kafka.common.message.CreateTopicsRequestData.CreatableTopicConfig;
import org.apache.kafka.common.message.CreateTopicsResponseData;
import org.apache.kafka.common.message.CreateTopicsResponseData.CreatableTopicResult;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.CreateTopicsRequest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class CreateTopicsHandlerTest {

    private static final short LATEST = 7;
    private static final int DEFAULT_PARTITIONS = 2;

    private final TopicRegistry registry = new TopicRegistry(1);
    private final CreateTopicsHandler handler = new CreateTopicsHandler(registry, DEFAULT_PARTITIONS);

    @ParameterizedTest
    @ValueSource(shorts = {5, 6, 7})
    void createsTopic(short version) {
        CreatableTopicResult result = send(version, false, topic("orders", 3, (short) 1));

        assertEquals(Errors.NONE.code(), result.errorCode());
        assertNull(result.errorMessage());
        assertEquals(3, result.numPartitions());
        assertEquals(1, result.replicationFactor());
        assertEquals(3, registry.find("orders").orElseThrow().partitions().size());
        if (version >= 7) {
            assertEquals(registry.find("orders").orElseThrow().id(), toJavaUuid(result.topicId()));
        }
    }

    @Test
    void usesBrokerDefaultsWhenClientSendsMinusOne() {
        CreatableTopicResult result = send(LATEST, false, topic("orders", -1, (short) -1));

        assertEquals(Errors.NONE.code(), result.errorCode());
        assertEquals(DEFAULT_PARTITIONS, result.numPartitions());
        assertEquals(1, result.replicationFactor());
    }

    @Test
    void rejectsExistingTopic() {
        registry.create("orders", 1);

        CreatableTopicResult result = send(LATEST, false, topic("orders", 1, (short) 1));

        assertEquals(Errors.TOPIC_ALREADY_EXISTS.code(), result.errorCode());
        assertEquals("Topic 'orders' already exists.", result.errorMessage());
        assertEquals(-1, result.numPartitions());
        assertEquals(Uuid.ZERO_UUID, result.topicId());
    }

    @Test
    void rejectsIllegalName() {
        CreatableTopicResult result = send(LATEST, false, topic("bad name", 1, (short) 1));

        assertEquals(Errors.INVALID_TOPIC_EXCEPTION.code(), result.errorCode());
        assertTrue(registry.find("bad name").isEmpty());
    }

    @Test
    void rejectsZeroPartitions() {
        assertEquals(Errors.INVALID_PARTITIONS.code(), send(LATEST, false, topic("orders", 0, (short) 1)).errorCode());
    }

    @Test
    void rejectsReplicationFactorLargerThanBrokerCount() {
        CreatableTopicResult result = send(LATEST, false, topic("orders", 1, (short) 3));

        assertEquals(Errors.INVALID_REPLICATION_FACTOR.code(), result.errorCode());
        assertTrue(result.errorMessage().contains("only 1 broker(s)"));
    }

    @Test
    void rejectsTopicConfigs() {
        CreatableTopic withConfig = topic("orders", 1, (short) 1);
        withConfig.configs().add(new CreatableTopicConfig().setName("retention.ms").setValue("1000"));

        assertEquals(Errors.INVALID_CONFIG.code(), send(LATEST, false, withConfig).errorCode());
    }

    @Test
    void validateOnlyDoesNotCreate() {
        CreatableTopicResult result = send(LATEST, true, topic("orders", 4, (short) 1));

        assertEquals(Errors.NONE.code(), result.errorCode());
        assertEquals(4, result.numPartitions());
        assertTrue(registry.find("orders").isEmpty());
    }

    @Test
    void createsSomeTopicsEvenWhenOthersFail() {
        CreateTopicsResponseData response = sendAll(LATEST, false,
                topic("orders", 1, (short) 1),
                topic("bad name", 1, (short) 1));

        assertEquals(Errors.NONE.code(), response.topics().find("orders").errorCode());
        assertEquals(Errors.INVALID_TOPIC_EXCEPTION.code(), response.topics().find("bad name").errorCode());
        assertTrue(registry.find("orders").isPresent());
    }

    @Test
    void topicIdDiffersPerTopic() {
        CreateTopicsResponseData response = sendAll(LATEST, false,
                topic("a", 1, (short) 1),
                topic("b", 1, (short) 1));

        assertNotEquals(response.topics().find("a").topicId(), response.topics().find("b").topicId());
    }

    private CreatableTopicResult send(short version, boolean validateOnly, CreatableTopic topic) {
        return sendAll(version, validateOnly, topic).topics().find(topic.name());
    }

    private CreateTopicsResponseData sendAll(short version, boolean validateOnly, CreatableTopic... topics) {
        CreateTopicsRequestData data = new CreateTopicsRequestData().setTimeoutMs(5000).setValidateOnly(validateOnly);
        for (CreatableTopic topic : topics) {
            data.topics().add(topic);
        }
        ByteReader reader = new ByteReader(KafkaWire.serialize(new CreateTopicsRequest.Builder(data).build(version), 1));
        RequestHeader header = RequestHeader.parse(reader);

        byte[] body = handler.handle(header.apiVersion(), reader);
        assertEquals(0, reader.remaining(), "request body must be fully consumed");

        ByteBuffer buffer = ByteBuffer.wrap(body);
        CreateTopicsResponseData response = new CreateTopicsResponseData(new ByteBufferAccessor(buffer), version);
        assertEquals(0, buffer.remaining(), "response must be fully consumed");
        return response;
    }

    private static CreatableTopic topic(String name, int numPartitions, short replicationFactor) {
        return new CreatableTopic().setName(name).setNumPartitions(numPartitions).setReplicationFactor(replicationFactor);
    }

    private static java.util.UUID toJavaUuid(Uuid uuid) {
        return new java.util.UUID(uuid.getMostSignificantBits(), uuid.getLeastSignificantBits());
    }
}
