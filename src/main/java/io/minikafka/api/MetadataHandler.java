package io.minikafka.api;

import io.minikafka.cluster.BrokerNode;
import io.minikafka.protocol.ByteReader;
import io.minikafka.protocol.ByteWriter;
import io.minikafka.protocol.ErrorCode;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

public final class MetadataHandler {

    private static final int THROTTLE_TIME_MS = 0;
    private static final int AUTHORIZED_OPERATIONS_NOT_REQUESTED = Integer.MIN_VALUE;
    private static final short FIRST_VERSION_WITH_TOP_LEVEL_ERROR = 13;

    private final BrokerNode self;
    private final String clusterId;

    public MetadataHandler(BrokerNode self, String clusterId) {
        this.self = self;
        this.clusterId = clusterId;
    }

    public byte[] handle(short version, ByteReader body) {
        MetadataRequest request = MetadataRequest.read(body);
        return encode(version, request);
    }

    private byte[] encode(short version, MetadataRequest request) {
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

        List<RequestedTopic> topics = request.isAllTopics() ? List.of() : request.topics();
        writer.writeCompactArrayLength(topics.size());
        for (RequestedTopic topic : topics) {
            writeUnknownTopic(writer, topic);
        }

        if (version >= FIRST_VERSION_WITH_TOP_LEVEL_ERROR) {
            writer.writeInt16(ErrorCode.NONE.code());
        }
        writer.writeEmptyTaggedFields();
        return writer.toByteArray();
    }

    private static void writeUnknownTopic(ByteWriter writer, RequestedTopic topic) {
        ErrorCode error = topic.name() == null ? ErrorCode.UNKNOWN_TOPIC_ID : ErrorCode.UNKNOWN_TOPIC_OR_PARTITION;
        writer.writeInt16(error.code())
                .writeCompactNullableString(topic.name())
                .writeUuid(topic.id())
                .writeBoolean(false)
                .writeCompactArrayLength(0)
                .writeInt32(AUTHORIZED_OPERATIONS_NOT_REQUESTED)
                .writeEmptyTaggedFields();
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
