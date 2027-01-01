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
        assertEquals(9092, ServerConfig.from(new Properties(), Map.of()).port());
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
