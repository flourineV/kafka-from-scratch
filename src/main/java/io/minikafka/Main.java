package io.minikafka;

import io.github.cdimascio.dotenv.Dotenv;
import io.minikafka.network.KafkaServer;
import java.io.IOException;

public class Main {

    private static final String PORT_ENV = "MINIKAFKA_PORT";
    private static final int DEFAULT_PORT = 9092;

    public static void main(String[] args) throws IOException {
        Dotenv env = Dotenv.configure().ignoreIfMissing().load();
        int port = Integer.parseInt(env.get(PORT_ENV, String.valueOf(DEFAULT_PORT)));

        try (KafkaServer server = new KafkaServer(port)) {
            System.out.println("MiniKafka listening on port " + server.port());

            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                System.out.println("Shutting down...");
                server.close();
            }));

            server.serve();
        }
        System.out.println("Stopped.");
    }
}
