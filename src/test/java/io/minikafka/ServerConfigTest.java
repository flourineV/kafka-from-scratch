package io.minikafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ServerConfigTest {

    @Test
    void usesDefaultsWhenNothingIsSet() {
        ServerConfig config = ServerConfig.from(new Properties(), Map.of());

        assertEquals(9092, config.port());
        assertEquals(1, config.nodeId());
        assertEquals("localhost", config.advertisedHost());
        assertEquals("minikafka-cluster", config.clusterId());
        assertEquals(1, config.numPartitions());
        assertEquals(true, config.autoCreateTopicsEnable());
    }

    @Test
    void readsTopicDefaults() {
        Properties properties = properties("num.partitions", "6");

        ServerConfig config = ServerConfig.from(properties, Map.of("MINIKAFKA_AUTO_CREATE_TOPICS_ENABLE", "FALSE"));

        assertEquals(6, config.numPartitions());
        assertEquals(false, config.autoCreateTopicsEnable());
    }

    @Test
    void rejectsInvalidTopicDefaults() {
        assertThrows(IllegalArgumentException.class,
                () -> ServerConfig.from(properties("num.partitions", "0"), Map.of()));
        var error = assertThrows(IllegalArgumentException.class,
                () -> ServerConfig.from(properties("auto.create.topics.enable", "yes"), Map.of()));
        assertEquals("'auto.create.topics.enable' must be true or false, got 'yes'", error.getMessage());
    }

    @Test
    void readsBrokerIdentityFromFileAndEnvironment() {
        Properties properties = new Properties();
        properties.setProperty("node.id", "3");
        properties.setProperty("advertised.host", "broker-3.internal");
        properties.setProperty("cluster.id", "from-file");

        ServerConfig config = ServerConfig.from(properties, Map.of("MINIKAFKA_CLUSTER_ID", "from-env"));

        assertEquals(3, config.nodeId());
        assertEquals("broker-3.internal", config.advertisedHost());
        assertEquals("from-env", config.clusterId());
    }

    @Test
    void rejectsNegativeNodeId() {
        assertThrows(IllegalArgumentException.class,
                () -> ServerConfig.from(new Properties(), Map.of("MINIKAFKA_NODE_ID", "-1")));
    }

    @Test
    void readsValueFromFile(@TempDir Path dir) throws IOException {
        Path file = dir.resolve("server.properties");
        Files.writeString(file, "# comment\nport=9093\n");

        assertEquals(9093, ServerConfig.load(file, Map.of()).port());
    }

    @Test
    void environmentOverridesFile() {
        Properties properties = properties("port", "9093");

        assertEquals(9094, ServerConfig.from(properties, Map.of("MINIKAFKA_PORT", "9094")).port());
    }

    @Test
    void blankEnvironmentValueDoesNotOverride() {
        Properties properties = properties("port", "9093");

        assertEquals(9093, ServerConfig.from(properties, Map.of("MINIKAFKA_PORT", "  ")).port());
    }

    @Test
    void environmentNameFollowsKey() {
        assertEquals("MINIKAFKA_PORT", ServerConfig.envName("port"));
        assertEquals("MINIKAFKA_LOG_DIRS", ServerConfig.envName("log.dirs"));
    }

    @Test
    void rejectsNonIntegerPort() {
        var error = assertThrows(IllegalArgumentException.class,
                () -> ServerConfig.from(properties("port", "abc"), Map.of()));
        assertEquals("'port' must be an integer, got 'abc'", error.getMessage());
    }

    @Test
    void rejectsOutOfRangePort() {
        assertThrows(IllegalArgumentException.class,
                () -> ServerConfig.from(new Properties(), Map.of("MINIKAFKA_PORT", "70000")));
    }

    @Test
    void loadWithoutFileUsesDefaultsAndEnvironment() throws IOException {
        assertEquals(9095, ServerConfig.load(null, Map.of("MINIKAFKA_PORT", "9095")).port());
    }

    private static Properties properties(String key, String value) {
        Properties properties = new Properties();
        properties.setProperty(key, value);
        return properties;
    }
}
