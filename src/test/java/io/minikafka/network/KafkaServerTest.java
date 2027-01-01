package io.minikafka.network;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.minikafka.Broker;
import io.minikafka.ServerConfig;
import io.minikafka.testing.KafkaWire;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.message.ApiVersionsResponseData;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.ApiVersionsRequest;
import org.apache.kafka.common.requests.MetadataRequest;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class KafkaServerTest {

    private static final short API_VERSIONS_V4 = 4;
    private static final short METADATA_V13 = 13;
    private static final int NODE_ID = 1;
    private static final int DEFAULT_PARTITIONS = 1;

    private Broker broker;

    @BeforeEach
    void start() throws IOException {
        broker = new Broker(new ServerConfig(0, NODE_ID, "localhost", "test-cluster", DEFAULT_PARTITIONS, true));
        Thread.ofVirtual().start(() -> {
            try {
                broker.serve();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });
    }

    @AfterEach
    void stop() {
        broker.close();
    }

    @Test
    void answersApiVersionsWithHeaderV0() throws IOException {
        try (Socket socket = connect()) {
            var in = new DataInputStream(socket.getInputStream());
            var out = new DataOutputStream(socket.getOutputStream());

            send(out, new ApiVersionsRequest.Builder().build(API_VERSIONS_V4), 311908132);
            Response response = readResponse(in, false);

            assertEquals(311908132, response.correlationId());
            ByteBuffer body = ByteBuffer.wrap(response.body());
            var data = new ApiVersionsResponseData(new ByteBufferAccessor(body), API_VERSIONS_V4);
            assertEquals(0, body.remaining());
            assertEquals(Errors.NONE.code(), data.errorCode());
            assertEquals(4, data.apiKeys().find(ApiKeys.API_VERSIONS.id).maxVersion());
            assertEquals(13, data.apiKeys().find(ApiKeys.METADATA.id).maxVersion());
            assertEquals(7, data.apiKeys().find(ApiKeys.CREATE_TOPICS.id).maxVersion());
        }
    }

    @Test
    void answersMetadataWithHeaderV1() throws IOException {
        try (Socket socket = connect()) {
            var in = new DataInputStream(socket.getInputStream());
            var out = new DataOutputStream(socket.getOutputStream());

            send(out, new MetadataRequest.Builder(List.of("orders"), false).build(METADATA_V13), 99);
            Response response = readResponse(in, true);

            assertEquals(99, response.correlationId());
            ByteBuffer body = ByteBuffer.wrap(response.body());
            var data = new MetadataResponseData(new ByteBufferAccessor(body), METADATA_V13);
            assertEquals(0, body.remaining());
            assertEquals(broker.self().port(), data.brokers().iterator().next().port());
            assertEquals(Errors.UNKNOWN_TOPIC_OR_PARTITION.code(), data.topics().find("orders").errorCode());
        }
    }

    @Test
    void handlesMultipleRequestsOnOneConnection() throws IOException {
        try (Socket socket = connect()) {
            var in = new DataInputStream(socket.getInputStream());
            var out = new DataOutputStream(socket.getOutputStream());

            for (int correlationId = 1; correlationId <= 3; correlationId++) {
                send(out, new ApiVersionsRequest.Builder().build(API_VERSIONS_V4), correlationId);
                assertEquals(correlationId, readResponse(in, false).correlationId());
            }
        }
    }

    @Test
    void realAdminClientCreatesListsAndDescribesTopics() throws Exception {
        try (Admin admin = Admin.create(adminProps())) {
            assertTrue(admin.listTopics().names().get(10, TimeUnit.SECONDS).isEmpty());

            admin.createTopics(List.of(new NewTopic("orders", 3, (short) 1))).all().get(10, TimeUnit.SECONDS);

            assertEquals(Set.of("orders"), admin.listTopics().names().get(10, TimeUnit.SECONDS));
            TopicDescription description = admin.describeTopics(List.of("orders"))
                    .allTopicNames().get(10, TimeUnit.SECONDS).get("orders");
            assertEquals(3, description.partitions().size());
            for (TopicPartitionInfo partition : description.partitions()) {
                assertEquals(NODE_ID, partition.leader().id());
                assertEquals(1, partition.replicas().size());
                assertEquals(1, partition.isr().size());
            }
        }
    }

    @Test
    void realAdminClientGetsTopicExistsException() throws Exception {
        try (Admin admin = Admin.create(adminProps())) {
            admin.createTopics(List.of(new NewTopic("orders", 1, (short) 1))).all().get(10, TimeUnit.SECONDS);

            ExecutionException error = assertThrows(ExecutionException.class, () ->
                    admin.createTopics(List.of(new NewTopic("orders", 1, (short) 1))).all().get(10, TimeUnit.SECONDS));
            assertInstanceOf(TopicExistsException.class, error.getCause());
        }
    }

    @Test
    void realProducerAutoCreatesTopicFromMetadata() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:" + broker.self().port());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "false");
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "5000");

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            List<PartitionInfo> partitions = producer.partitionsFor("transactions");

            assertEquals(DEFAULT_PARTITIONS, partitions.size());
            assertEquals(NODE_ID, partitions.get(0).leader().id());
            assertTrue(broker.topics().find("transactions").isPresent());
        }
    }

    @Test
    void closesConnectionOnInvalidSize() throws IOException {
        try (Socket socket = connect()) {
            var in = new DataInputStream(socket.getInputStream());
            var out = new DataOutputStream(socket.getOutputStream());

            out.writeInt(-1);
            out.flush();

            assertEquals(-1, in.read());
        }
    }

    @Test
    void closesConnectionOnUnknownApiKey() throws IOException {
        try (Socket socket = connect()) {
            var in = new DataInputStream(socket.getInputStream());
            var out = new DataOutputStream(socket.getOutputStream());

            out.writeInt(8);
            out.writeShort(999);
            out.writeShort(0);
            out.writeInt(1);
            out.flush();

            assertEquals(-1, in.read());
        }
    }

    @Test
    void closesConnectionOnUnsupportedMetadataVersion() throws IOException {
        try (Socket socket = connect()) {
            var in = new DataInputStream(socket.getInputStream());
            var out = new DataOutputStream(socket.getOutputStream());

            send(out, MetadataRequest.Builder.allTopics().build((short) 11), 1);

            assertEquals(-1, in.read());
        }
    }

    private Properties adminProps() {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:" + broker.self().port());
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000");
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "5000");
        return props;
    }

    private Socket connect() throws IOException {
        Socket socket = new Socket("localhost", broker.self().port());
        socket.setSoTimeout(5_000);
        return socket;
    }

    private static void send(DataOutputStream out, AbstractRequest request, int correlationId) throws IOException {
        ByteBuffer payload = KafkaWire.serialize(request, correlationId);
        out.writeInt(payload.remaining());
        out.write(payload.array(), payload.arrayOffset() + payload.position(), payload.remaining());
        out.flush();
    }

    private static Response readResponse(DataInputStream in, boolean flexibleHeader) throws IOException {
        int size = in.readInt();
        int correlationId = in.readInt();
        int headerSize = Integer.BYTES;
        if (flexibleHeader) {
            assertEquals(0, in.readByte(), "response header v1 must end with empty tagged fields");
            headerSize++;
        }
        byte[] body = new byte[size - headerSize];
        in.readFully(body);
        return new Response(correlationId, body);
    }

    private record Response(int correlationId, byte[] body) {
    }
}
