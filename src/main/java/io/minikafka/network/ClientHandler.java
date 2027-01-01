package io.minikafka.network;

import io.minikafka.api.RequestDispatcher;
import io.minikafka.protocol.ByteReader;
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
    private final RequestDispatcher dispatcher;

    ClientHandler(Socket socket, RequestDispatcher dispatcher) {
        this.socket = socket;
        this.remote = socket.getRemoteSocketAddress();
        this.dispatcher = dispatcher;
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
                ByteReader reader = new ByteReader(ByteBuffer.wrap(payload));
                RequestHeader header = RequestHeader.parse(reader);
                System.out.println("Request from " + remote + ": " + header);

                writeResponse(out, dispatcher.dispatch(header, reader));
            }
        } catch (IllegalArgumentException e) {
            System.out.println("Malformed request from " + remote + ": " + e.getMessage());
        } catch (IOException e) {
            System.out.println("Connection error " + remote + ": " + e.getMessage());
        }
        System.out.println("Client disconnected: " + remote);
    }

    private static void writeResponse(DataOutputStream out, byte[] response) throws IOException {
        out.writeInt(response.length);
        out.write(response);
        out.flush();
    }
}
