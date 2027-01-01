package io.minikafka;

import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;

public record ServerConfig(int port, int nodeId, String advertisedHost, String clusterId) {

    public static final String PORT = "port";
    public static final String NODE_ID = "node.id";
    public static final String ADVERTISED_HOST = "advertised.host";
    public static final String CLUSTER_ID = "cluster.id";
    public static final String ENV_PREFIX = "MINIKAFKA_";

    private static final int DEFAULT_PORT = 9092;
    private static final int DEFAULT_NODE_ID = 1;
    private static final String DEFAULT_ADVERTISED_HOST = "localhost";
    private static final String DEFAULT_CLUSTER_ID = "minikafka-cluster";

    public ServerConfig {
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("'" + PORT + "' must be in [0, 65535], got " + port);
        }
        if (nodeId < 0) {
            throw new IllegalArgumentException("'" + NODE_ID + "' must be >= 0, got " + nodeId);
        }
    }

    public static ServerConfig load(Path file, Map<String, String> env) throws IOException {
        Properties properties = new Properties();
        if (file != null) {
            try (Reader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
                properties.load(reader);
            }
        }
        return from(properties, env);
    }

    static ServerConfig from(Properties properties, Map<String, String> env) {
        return new ServerConfig(
                getInt(properties, env, PORT, DEFAULT_PORT),
                getInt(properties, env, NODE_ID, DEFAULT_NODE_ID),
                getString(properties, env, ADVERTISED_HOST, DEFAULT_ADVERTISED_HOST),
                getString(properties, env, CLUSTER_ID, DEFAULT_CLUSTER_ID));
    }

    static String envName(String key) {
        return ENV_PREFIX + key.toUpperCase(Locale.ROOT).replace('.', '_');
    }

    private static int getInt(Properties properties, Map<String, String> env, String key, int defaultValue) {
        String value = lookup(properties, env, key);
        if (value == null) {
            return defaultValue;
        }
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("'" + key + "' must be an integer, got '" + value + "'", e);
        }
    }

    private static String getString(Properties properties, Map<String, String> env, String key, String defaultValue) {
        String value = lookup(properties, env, key);
        return value == null ? defaultValue : value;
    }

    private static String lookup(Properties properties, Map<String, String> env, String key) {
        String fromEnv = env.get(envName(key));
        if (fromEnv != null && !fromEnv.isBlank()) {
            return fromEnv.trim();
        }
        String fromFile = properties.getProperty(key);
        if (fromFile != null && !fromFile.isBlank()) {
            return fromFile.trim();
        }
        return null;
    }
}
