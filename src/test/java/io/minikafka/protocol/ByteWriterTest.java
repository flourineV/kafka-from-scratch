package io.minikafka.protocol;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;

import org.junit.jupiter.api.Test;

class ByteWriterTest {

    @Test
    void writesBigEndianIntegers() {
        byte[] bytes = new ByteWriter().writeInt16((short) 0x1234).writeInt32(0x56789ABC).toByteArray();
        assertArrayEquals(bytes(0x12, 0x34, 0x56, 0x78, 0x9A, 0xBC), bytes);
    }

    @Test
    void writesNegativeInt16() {
        assertArrayEquals(bytes(0xFF, 0xFF), new ByteWriter().writeInt16((short) -1).toByteArray());
    }

    @Test
    void writesUnsignedVarint() {
        assertArrayEquals(bytes(0x00), varint(0));
        assertArrayEquals(bytes(0x01), varint(1));
        assertArrayEquals(bytes(0x7F), varint(127));
        assertArrayEquals(bytes(0x80, 0x01), varint(128));
        assertArrayEquals(bytes(0xAC, 0x02), varint(300));
        assertArrayEquals(bytes(0xFF, 0xFF, 0xFF, 0xFF, 0x0F), varint(-1));
    }

    @Test
    void compactArrayLengthIsLengthPlusOne() {
        assertArrayEquals(bytes(0x01), new ByteWriter().writeCompactArrayLength(0).toByteArray());
        assertArrayEquals(bytes(0x04), new ByteWriter().writeCompactArrayLength(3).toByteArray());
    }

    private static byte[] varint(int value) {
        return new ByteWriter().writeUnsignedVarint(value).toByteArray();
    }

    private static byte[] bytes(int... values) {
        byte[] result = new byte[values.length];
        for (int i = 0; i < values.length; i++) {
            result[i] = (byte) values[i];
        }
        return result;
    }
}
