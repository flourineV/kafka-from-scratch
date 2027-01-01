package io.minikafka.network;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class KafkaServerTest {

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
    void echoesCorrelationId() throws IOException {
        try (Socket socket = connect()) {
            var in = new DataInputStream(socket.getInputStream());
            var out = new DataOutputStream(socket.getOutputStream());

            sendRequest(out, 311908132);

            assertEquals(4, in.readInt());
            assertEquals(311908132, in.readInt());
        }
    }

    @Test
    void handlesMultipleRequestsOnOneConnection() throws IOException {
        try (Socket socket = connect()) {
            var in = new DataInputStream(socket.getInputStream());
            var out = new DataOutputStream(socket.getOutputStream());

            for (int correlationId = 1; correlationId <= 3; correlationId++) {
                sendRequest(out, correlationId);
                assertEquals(4, in.readInt());
                assertEquals(correlationId, in.readInt());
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

            assertEquals(-1, in.read()); // server closed the connection -> EOF
        }
    }

    private Socket connect() throws IOException {
        Socket socket = new Socket("localhost", server.port());
        socket.setSoTimeout(5_000); // never let a test hang forever
        return socket;
    }

    private static void sendRequest(DataOutputStream out, int correlationId) throws IOException {
        byte[] clientId = "test".getBytes();
        int size = 2 + 2 + 4 + 2 + clientId.length;
        out.writeInt(size);
        out.writeShort(18); // api_key = ApiVersions
        out.writeShort(4);  // api_version
        out.writeInt(correlationId);
        out.writeShort(clientId.length);
        out.write(clientId);
        out.flush();
    }
}
