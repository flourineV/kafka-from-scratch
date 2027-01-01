package io.minikafka.network;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.nio.ByteBuffer;
import org.apache.kafka.common.message.ApiVersionsResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.requests.ApiVersionsRequest;
import org.apache.kafka.common.requests.RequestHeader;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class KafkaServerTest {

    private static final short API_VERSIONS_V4 = 4;

    private KafkaServer server;

    @BeforeEach
    void start() throws IOException {
        server = new KafkaServer(0);
        Thread.ofVirtual().start(() -> {
            try {
                server.serve();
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
    void answersRealApiVersionsRequest() throws IOException {
        try (Socket socket = connect()) {
            var in = new DataInputStream(socket.getInputStream());
            var out = new DataOutputStream(socket.getOutputStream());

            sendApiVersionsRequest(out, 311908132);
            Response response = readResponse(in);

            assertEquals(311908132, response.correlationId());
            ApiVersionsResponseData data = parseApiVersions(response.body(), API_VERSIONS_V4);
            assertEquals(Errors.NONE.code(), data.errorCode());
            assertEquals(4, data.apiKeys().find(ApiKeys.API_VERSIONS.id).maxVersion());
        }
    }

    @Test
    void handlesMultipleRequestsOnOneConnection() throws IOException {
        try (Socket socket = connect()) {
            var in = new DataInputStream(socket.getInputStream());
            var out = new DataOutputStream(socket.getOutputStream());

            for (int correlationId = 1; correlationId <= 3; correlationId++) {
                sendApiVersionsRequest(out, correlationId);
                assertEquals(correlationId, readResponse(in).correlationId());
            }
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

    private Socket connect() throws IOException {
        Socket socket = new Socket("localhost", server.port());
        socket.setSoTimeout(5_000);
        return socket;
    }

    private static void sendApiVersionsRequest(DataOutputStream out, int correlationId) throws IOException {
        RequestHeader header = new RequestHeader(ApiKeys.API_VERSIONS, API_VERSIONS_V4, "test", correlationId);
        ByteBuffer payload = new ApiVersionsRequest.Builder().build(API_VERSIONS_V4).serializeWithHeader(header);

        out.writeInt(payload.remaining());
        out.write(payload.array(), payload.arrayOffset() + payload.position(), payload.remaining());
        out.flush();
    }

    private static Response readResponse(DataInputStream in) throws IOException {
        int size = in.readInt();
        int correlationId = in.readInt();
        byte[] body = new byte[size - Integer.BYTES];
        in.readFully(body);
        return new Response(correlationId, body);
    }

    private static ApiVersionsResponseData parseApiVersions(byte[] body, short version) {
        ByteBuffer buffer = ByteBuffer.wrap(body);
        ApiVersionsResponseData data = new ApiVersionsResponseData(new ByteBufferAccessor(buffer), version);
        assertEquals(0, buffer.remaining(), "every byte must be consumed");
        return data;
    }

    private record Response(int correlationId, byte[] body) {
    }
}
