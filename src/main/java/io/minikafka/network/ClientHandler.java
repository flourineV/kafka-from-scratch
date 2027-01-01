package io.minikafka.network;

import io.minikafka.api.RequestDispatcher;
import io.minikafka.protocol.RequestHeader;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.Socket;
import java.net.SocketAddress;
import java.nio.ByteBuffer;

final class ClientHandler implements Runnable {

    private static final int MAX_REQUEST_SIZE = 100 * 1024 * 1024;

    private final Socket socket;
    private final SocketAddress remote;

    ClientHandler(Socket socket) {
        this.socket = socket;
        this.remote = socket.getRemoteSocketAddress();
    }

    @Override
    public void run() {
        System.out.println("Client connected: " + remote);
        try (socket;
             DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()))) {

            while (true) {
                int size;
                try {
                    size = in.readInt();
                } catch (EOFException e) {
                    break;
                }
                if (size < RequestHeader.MIN_SIZE || size > MAX_REQUEST_SIZE) {
                    System.out.println("Invalid message_size " + size + " from " + remote + ", closing");
                    break;
                }

                byte[] payload = new byte[size];
                in.readFully(payload);
                RequestHeader header = RequestHeader.parse(ByteBuffer.wrap(payload));
                System.out.println("Request from " + remote + ": " + header);

                byte[] body = RequestDispatcher.dispatch(header);
                writeResponse(out, header.correlationId(), body);
            }
        } catch (IllegalArgumentException e) {
            System.out.println("Malformed request from " + remote + ": " + e.getMessage());
        } catch (IOException e) {
            System.out.println("Connection error " + remote + ": " + e.getMessage());
        }
        System.out.println("Client disconnected: " + remote);
    }

    private static void writeResponse(DataOutputStream out, int correlationId, byte[] body) throws IOException {
        out.writeInt(Integer.BYTES + body.length);
        out.writeInt(correlationId);
        out.write(body);
        out.flush();
    }
}
