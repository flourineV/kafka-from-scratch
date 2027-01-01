package io.minikafka.protocol;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class ByteReaderTest {

    @Test
    void readsWhatByteWriterWrites() {
        UUID id = UUID.randomUUID();
        byte[] bytes = new ByteWriter()
                .writeBoolean(true)
                .writeBoolean(false)
                .writeInt16((short) -2)
                .writeInt32(123456789)
                .writeInt64(-5L)
                .writeUuid(id)
                .writeUnsignedVarint(300)
                .writeCompactString("hello")
                .writeCompactNullableString(null)
                .writeCompactArrayLength(3)
                .writeCompactArrayLength(-1)
                .toByteArray();

        ByteReader reader = new ByteReader(ByteBuffer.wrap(bytes));

        assertTrue(reader.readBoolean());
        assertFalse(reader.readBoolean());
        assertEquals(-2, reader.readInt16());
        assertEquals(123456789, reader.readInt32());
        assertEquals(-5L, reader.readInt64());
        assertEquals(id, reader.readUuid());
        assertEquals(300, reader.readUnsignedVarint());
        assertEquals("hello", reader.readCompactString());
        assertNull(reader.readCompactNullableString());
        assertEquals(3, reader.readCompactArrayLength());
        assertEquals(-1, reader.readCompactArrayLength());
        assertEquals(0, reader.remaining());
    }

    @Test
    void readsNullableString() {
        ByteReader reader = reader(0x00, 0x02, 'h', 'i', 0xFF, 0xFF);
        assertEquals("hi", reader.readNullableString());
        assertNull(reader.readNullableString());
    }

    @Test
    void skipsTaggedFields() {
        ByteReader reader = reader(0x02, 0x00, 0x01, 0xAA, 0x05, 0x02, 0xBB, 0xCC, 0x7F);
        reader.skipTaggedFields();
        assertEquals(0x7F, reader.readInt8());
    }

    @Test
    void rejectsReadingPastTheEnd() {
        assertThrows(IllegalArgumentException.class, () -> reader(0x00).readInt32());
        assertThrows(IllegalArgumentException.class, () -> reader(0x0A, 'x').readCompactString());
    }

    @Test
    void rejectsNullForNonNullableCompactString() {
        assertThrows(IllegalArgumentException.class, () -> reader(0x00).readCompactString());
    }

    @Test
    void rejectsVarintLongerThanFiveBytes() {
        assertThrows(IllegalArgumentException.class, () -> reader(0x80, 0x80, 0x80, 0x80, 0x80, 0x01).readUnsignedVarint());
    }

    private static ByteReader reader(int... values) {
        byte[] bytes = new byte[values.length];
        for (int i = 0; i < values.length; i++) {
            bytes[i] = (byte) values[i];
        }
        return new ByteReader(ByteBuffer.wrap(bytes));
    }
}
