package io.minikafka.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TopicTest {

    @ParameterizedTest
    @ValueSource(strings = {"orders", "orders.v2", "orders_v2", "orders-v2", "ORDERS", "a"})
    void acceptsLegalNames(String name) {
        assertFalse(Topic.validateName(name).isPresent());
    }

    @ParameterizedTest
    @ValueSource(strings = {"", ".", "..", "has space", "slash/name", "ưu-tiên", "colon:name"})
    void rejectsIllegalNames(String name) {
        assertTrue(Topic.validateName(name).isPresent());
    }

    @ParameterizedTest
    @ValueSource(ints = {249, 250})
    void limitsNameLength(int length) {
        String name = "a".repeat(length);
        assertEquals(length > Topic.MAX_NAME_LENGTH, Topic.validateName(name).isPresent());
    }
}
