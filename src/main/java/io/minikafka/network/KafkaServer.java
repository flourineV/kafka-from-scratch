package io.minikafka.network;

import io.minikafka.api.RequestDispatcher;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;

public final class KafkaServer implements AutoCloseable {

    private final ServerSocket serverSocket;
    private final ExecutorService clients = Executors.newVirtualThreadPerTaskExecutor();

    public KafkaServer(int port) throws IOException {
        serverSocket = new ServerSocket();
        try {
            serverSocket.setReuseAddress(true);
            serverSocket.bind(new InetSocketAddress(port));
        } catch (IOException e) {
            serverSocket.close();
            throw e;
        }
    }

    public int port() {
        return serverSocket.getLocalPort();
    }

    @SuppressWarnings("resource")
    public void serve(RequestDispatcher dispatcher) throws IOException {
        while (true) {
            Socket client;
            try {
                client = serverSocket.accept();
            } catch (SocketException e) {
                if (serverSocket.isClosed()) {
                    return;
                }
                throw e;
            }
            try {
                clients.submit(new ClientHandler(client, dispatcher));
            } catch (RejectedExecutionException e) {
                client.close();
            }
        }
    }

    @Override
    public void close() {
        try {
            serverSocket.close();
        } catch (IOException ignored) {
        }
        clients.shutdownNow();
    }
}
