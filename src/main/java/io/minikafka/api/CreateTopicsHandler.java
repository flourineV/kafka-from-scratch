package io.minikafka.api;

import io.minikafka.cluster.Topic;
import io.minikafka.cluster.TopicRegistry;
import io.minikafka.protocol.ByteReader;
import io.minikafka.protocol.ByteWriter;
import io.minikafka.protocol.ErrorCode;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

public final class CreateTopicsHandler {

    private static final int THROTTLE_TIME_MS = 0;
    private static final short FIRST_VERSION_WITH_TOPIC_ID = 7;
    private static final int USE_DEFAULT_PARTITIONS = -1;
    private static final short USE_DEFAULT_REPLICATION_FACTOR = -1;
    private static final short DEFAULT_REPLICATION_FACTOR = 1;
    private static final UUID NO_TOPIC_ID = new UUID(0, 0);

    private final TopicRegistry topics;
    private final int defaultPartitions;

    public CreateTopicsHandler(TopicRegistry topics, int defaultPartitions) {
        this.topics = topics;
        this.defaultPartitions = defaultPartitions;
    }

    public byte[] handle(short version, ByteReader body) {
        CreateTopicsRequest request = CreateTopicsRequest.read(body);

        Map<String, TopicResult> results = new LinkedHashMap<>();
        for (CreatableTopic topic : request.topics()) {
            if (results.containsKey(topic.name())) {
                results.put(topic.name(), TopicResult.error(topic.name(), ErrorCode.INVALID_REQUEST,
                        "Create topics request contains duplicate topic name '" + topic.name() + "'"));
            } else {
                results.put(topic.name(), create(topic, request.validateOnly()));
            }
        }
        return encode(version, List.copyOf(results.values()));
    }

    private TopicResult create(CreatableTopic request, boolean validateOnly) {
        String name = request.name();

        Optional<String> invalidName = Topic.validateName(name);
        if (invalidName.isPresent()) {
            return TopicResult.error(name, ErrorCode.INVALID_TOPIC_EXCEPTION, invalidName.get());
        }
        if (request.hasManualAssignments()) {
            return TopicResult.error(name, ErrorCode.INVALID_REQUEST, "Manual partition assignment is not supported");
        }
        if (request.hasConfigs()) {
            return TopicResult.error(name, ErrorCode.INVALID_CONFIG, "Topic configs are not supported yet");
        }

        int numPartitions = request.numPartitions() == USE_DEFAULT_PARTITIONS
                ? defaultPartitions
                : request.numPartitions();
        if (numPartitions <= 0) {
            return TopicResult.error(name, ErrorCode.INVALID_PARTITIONS, "Number of partitions must be larger than 0.");
        }

        short replicationFactor = request.replicationFactor() == USE_DEFAULT_REPLICATION_FACTOR
                ? DEFAULT_REPLICATION_FACTOR
                : request.replicationFactor();
        if (replicationFactor <= 0) {
            return TopicResult.error(name, ErrorCode.INVALID_REPLICATION_FACTOR,
                    "Replication factor must be larger than 0.");
        }
        if (replicationFactor > topics.brokerCount()) {
            return TopicResult.error(name, ErrorCode.INVALID_REPLICATION_FACTOR,
                    "Unable to replicate the partition " + replicationFactor + " time(s): the target replication factor of "
                            + replicationFactor + " cannot be reached because only " + topics.brokerCount()
                            + " broker(s) are registered.");
        }

        if (topics.find(name).isPresent()) {
            return alreadyExists(name);
        }
        if (validateOnly) {
            return TopicResult.success(name, NO_TOPIC_ID, numPartitions, replicationFactor);
        }
        return topics.create(name, numPartitions)
                .map(created -> TopicResult.success(name, created.id(), numPartitions, replicationFactor))
                .orElseGet(() -> alreadyExists(name));
    }

    private static TopicResult alreadyExists(String name) {
        return TopicResult.error(name, ErrorCode.TOPIC_ALREADY_EXISTS, "Topic '" + name + "' already exists.");
    }

    private static byte[] encode(short version, List<TopicResult> results) {
        ByteWriter writer = new ByteWriter();
        writer.writeInt32(THROTTLE_TIME_MS);
        writer.writeCompactArrayLength(results.size());
        for (TopicResult result : results) {
            writer.writeCompactString(result.name());
            if (version >= FIRST_VERSION_WITH_TOPIC_ID) {
                writer.writeUuid(result.topicId());
            }
            writer.writeInt16(result.error().code())
                    .writeCompactNullableString(result.errorMessage())
                    .writeInt32(result.numPartitions())
                    .writeInt16(result.replicationFactor())
                    .writeCompactArrayLength(0)
                    .writeEmptyTaggedFields();
        }
        writer.writeEmptyTaggedFields();
        return writer.toByteArray();
    }

    record TopicResult(
            String name,
            UUID topicId,
            ErrorCode error,
            String errorMessage,
            int numPartitions,
            short replicationFactor) {

        static TopicResult success(String name, UUID topicId, int numPartitions, short replicationFactor) {
            return new TopicResult(name, topicId, ErrorCode.NONE, null, numPartitions, replicationFactor);
        }

        static TopicResult error(String name, ErrorCode error, String message) {
            return new TopicResult(name, NO_TOPIC_ID, error, message, -1, (short) -1);
        }
    }

    record CreatableTopic(
            String name,
            int numPartitions,
            short replicationFactor,
            int assignmentCount,
            int configCount) {

        boolean hasManualAssignments() {
            return assignmentCount > 0;
        }

        boolean hasConfigs() {
            return configCount > 0;
        }

        static CreatableTopic read(ByteReader body) {
            String name = body.readCompactString();
            int numPartitions = body.readInt32();
            short replicationFactor = body.readInt16();

            int assignmentCount = Math.max(body.readCompactArrayLength(), 0);
            for (int i = 0; i < assignmentCount; i++) {
                body.readInt32();
                int brokerCount = Math.max(body.readCompactArrayLength(), 0);
                for (int j = 0; j < brokerCount; j++) {
                    body.readInt32();
                }
                body.skipTaggedFields();
            }

            int configCount = Math.max(body.readCompactArrayLength(), 0);
            for (int i = 0; i < configCount; i++) {
                body.readCompactString();
                body.readCompactNullableString();
                body.skipTaggedFields();
            }

            body.skipTaggedFields();
            return new CreatableTopic(name, numPartitions, replicationFactor, assignmentCount, configCount);
        }
    }

    record CreateTopicsRequest(List<CreatableTopic> topics, int timeoutMs, boolean validateOnly) {

        static CreateTopicsRequest read(ByteReader body) {
            int count = Math.max(body.readCompactArrayLength(), 0);
            List<CreatableTopic> topics = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                topics.add(CreatableTopic.read(body));
            }
            int timeoutMs = body.readInt32();
            boolean validateOnly = body.readBoolean();
            body.skipTaggedFields();
            return new CreateTopicsRequest(topics, timeoutMs, validateOnly);
        }
    }
}
