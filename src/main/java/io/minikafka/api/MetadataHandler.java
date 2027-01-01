package io.minikafka.api;

import io.minikafka.cluster.BrokerNode;
import io.minikafka.cluster.Partition;
import io.minikafka.cluster.Topic;
import io.minikafka.cluster.TopicRegistry;
import io.minikafka.protocol.ByteReader;
import io.minikafka.protocol.ByteWriter;
import io.minikafka.protocol.ErrorCode;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public final class MetadataHandler {

    private static final int THROTTLE_TIME_MS = 0;
    private static final int AUTHORIZED_OPERATIONS_NOT_REQUESTED = Integer.MIN_VALUE;
    private static final short FIRST_VERSION_WITH_TOP_LEVEL_ERROR = 13;

    private final BrokerNode self;
    private final String clusterId;
    private final TopicRegistry topics;
    private final boolean autoCreateTopics;
    private final int defaultPartitions;

    public MetadataHandler(
            BrokerNode self,
            String clusterId,
            TopicRegistry topics,
            boolean autoCreateTopics,
            int defaultPartitions) {
        this.self = self;
        this.clusterId = clusterId;
        this.topics = topics;
        this.autoCreateTopics = autoCreateTopics;
        this.defaultPartitions = defaultPartitions;
    }

    public byte[] handle(short version, ByteReader body) {
        MetadataRequest request = MetadataRequest.read(body);
        return encode(version, describe(request));
    }

    private List<TopicMetadata> describe(MetadataRequest request) {
        if (request.isAllTopics()) {
            return topics.all().stream().map(TopicMetadata::found).toList();
        }
        List<TopicMetadata> result = new ArrayList<>();
        for (RequestedTopic requested : request.topics()) {
            result.add(requested.name() == null
                    ? describeById(requested.id())
                    : describeByName(requested.name(), request.allowAutoTopicCreation()));
        }
        return result;
    }

    private TopicMetadata describeById(UUID id) {
        return topics.find(id)
                .map(TopicMetadata::found)
                .orElseGet(() -> TopicMetadata.missing(ErrorCode.UNKNOWN_TOPIC_ID, null, id));
    }

    private TopicMetadata describeByName(String name, boolean allowAutoTopicCreation) {
        Optional<Topic> existing = topics.find(name);
        if (existing.isPresent()) {
            return TopicMetadata.found(existing.get());
        }
        if (!autoCreateTopics || !allowAutoTopicCreation) {
            return TopicMetadata.missing(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, name, TopicMetadata.NO_TOPIC_ID);
        }
        if (Topic.validateName(name).isPresent()) {
            return TopicMetadata.missing(ErrorCode.INVALID_TOPIC_EXCEPTION, name, TopicMetadata.NO_TOPIC_ID);
        }
        Optional<Topic> created = topics.create(name, defaultPartitions);
        created.ifPresent(topic -> System.out.println(
                "Auto-created topic '" + name + "' with " + defaultPartitions + " partition(s)"));
        return TopicMetadata.found(created.or(() -> topics.find(name)).orElseThrow());
    }

    private byte[] encode(short version, List<TopicMetadata> topicMetadata) {
        ByteWriter writer = new ByteWriter();
        writer.writeInt32(THROTTLE_TIME_MS);

        writer.writeCompactArrayLength(1);
        writer.writeInt32(self.id())
                .writeCompactString(self.host())
                .writeInt32(self.port())
                .writeCompactNullableString(null)
                .writeEmptyTaggedFields();

        writer.writeCompactNullableString(clusterId);
        writer.writeInt32(self.id());

        writer.writeCompactArrayLength(topicMetadata.size());
        for (TopicMetadata topic : topicMetadata) {
            writeTopic(writer, topic);
        }

        if (version >= FIRST_VERSION_WITH_TOP_LEVEL_ERROR) {
            writer.writeInt16(ErrorCode.NONE.code());
        }
        writer.writeEmptyTaggedFields();
        return writer.toByteArray();
    }

    private static void writeTopic(ByteWriter writer, TopicMetadata topic) {
        writer.writeInt16(topic.error().code())
                .writeCompactNullableString(topic.name())
                .writeUuid(topic.id())
                .writeBoolean(false);

        writer.writeCompactArrayLength(topic.partitions().size());
        for (Partition partition : topic.partitions()) {
            writer.writeInt16(ErrorCode.NONE.code())
                    .writeInt32(partition.index())
                    .writeInt32(partition.leaderId())
                    .writeInt32(partition.leaderEpoch())
                    .writeCompactInt32Array(partition.replicas())
                    .writeCompactInt32Array(partition.isr())
                    .writeCompactInt32Array(List.of())
                    .writeEmptyTaggedFields();
        }

        writer.writeInt32(AUTHORIZED_OPERATIONS_NOT_REQUESTED)
                .writeEmptyTaggedFields();
    }

    record TopicMetadata(ErrorCode error, String name, UUID id, List<Partition> partitions) {

        static final UUID NO_TOPIC_ID = new UUID(0, 0);

        static TopicMetadata found(Topic topic) {
            return new TopicMetadata(ErrorCode.NONE, topic.name(), topic.id(), topic.partitions());
        }

        static TopicMetadata missing(ErrorCode error, String name, UUID id) {
            return new TopicMetadata(error, name, id, List.of());
        }
    }

    record RequestedTopic(UUID id, String name) {
    }

    record MetadataRequest(
            List<RequestedTopic> topics,
            boolean allowAutoTopicCreation,
            boolean includeTopicAuthorizedOperations) {

        boolean isAllTopics() {
            return topics == null;
        }

        static MetadataRequest read(ByteReader body) {
            List<RequestedTopic> topics = null;
            int count = body.readCompactArrayLength();
            if (count >= 0) {
                topics = new ArrayList<>();
                for (int i = 0; i < count; i++) {
                    UUID id = body.readUuid();
                    String name = body.readCompactNullableString();
                    body.skipTaggedFields();
                    topics.add(new RequestedTopic(id, name));
                }
            }
            boolean allowAutoTopicCreation = body.readBoolean();
            boolean includeTopicAuthorizedOperations = body.readBoolean();
            body.skipTaggedFields();
            return new MetadataRequest(topics, allowAutoTopicCreation, includeTopicAuthorizedOperations);
        }
    }
}
