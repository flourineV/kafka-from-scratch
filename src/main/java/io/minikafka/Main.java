package io.minikafka;

import io.minikafka.network.KafkaServer;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

public class Main {

    private static final Path DEFAULT_CONFIG_FILE = Path.of("config", "server.properties");

    public static void main(String[] args) throws IOException {
        ServerConfig config;
        try {
            config = ServerConfig.load(resolveConfigFile(args), System.getenv());
        } catch (IllegalArgumentException | IOException e) {
            System.err.println("Invalid config: " + e.getMessage());
            System.err.println("Usage: java io.minikafka.Main [path/to/server.properties]");
            System.exit(1);
            return;
        }

        try (KafkaServer server = new KafkaServer(config.port())) {
            System.out.println("MiniKafka listening on port " + server.port());

            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                System.out.println("Shutting down...");
                server.close();
            }));

            server.serve();
        }
        System.out.println("Stopped.");
    }

    private static Path resolveConfigFile(String[] args) {
        if (args.length > 0) {
            Path file = Path.of(args[0]);
            if (!Files.isRegularFile(file)) {
                throw new IllegalArgumentException("config file not found: " + file.toAbsolutePath());
            }
            return file;
        }
        if (Files.isRegularFile(DEFAULT_CONFIG_FILE)) {
            return DEFAULT_CONFIG_FILE;
        }
        System.out.println("No config file at " + DEFAULT_CONFIG_FILE.toAbsolutePath() + ", using defaults");
        return null;
    }
}
