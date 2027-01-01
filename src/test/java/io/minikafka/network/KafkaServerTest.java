package io.minikafka.network;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.minikafka.api.MetadataHandler;
import io.minikafka.api.RequestDispatcher;
import io.minikafka.cluster.BrokerNode;
import io.minikafka.testing.KafkaWire;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.common.message.ApiVersionsResponseData;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.ApiVersionsRequest;
import org.apache.kafka.common.requests.MetadataRequest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class KafkaServerTest {

    private static final short API_VERSIONS_V4 = 4;
    private static final short METADATA_V13 = 13;

    private KafkaServer server;

    @BeforeEach
    void start() throws IOException {
        server = new KafkaServer(0);
        BrokerNode self = new BrokerNode(1, "localhost", server.port());
        RequestDispatcher dispatcher = new RequestDispatcher(new MetadataHandler(self, "test-cluster"));
        Thread.ofVirtual().start(() -> {
            try {
                server.serve(dispatcher);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        });
    }

    @AfterEach
    void stop() {
        server.close();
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
            assertEquals(12, data.apiKeys().find(ApiKeys.METADATA.id).minVersion());
            assertEquals(13, data.apiKeys().find(ApiKeys.METADATA.id).maxVersion());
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
            assertEquals(server.port(), data.brokers().iterator().next().port());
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
    void realAdminClientListsTopics() throws Exception {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:" + server.port());
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000");
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "5000");

        try (Admin admin = Admin.create(props)) {
            Set<String> topics = admin.listTopics().names().get(10, TimeUnit.SECONDS);
            assertTrue(topics.isEmpty());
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

    private Socket connect() throws IOException {
        Socket socket = new Socket("localhost", server.port());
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
