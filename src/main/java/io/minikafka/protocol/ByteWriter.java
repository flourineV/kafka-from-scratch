package io.minikafka.protocol;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;

public final class ByteWriter {

    private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();

    public ByteWriter writeBoolean(boolean value) {
        bytes.write(value ? 1 : 0);
        return this;
    }

    public ByteWriter writeInt16(short value) {
        bytes.write(value >>> 8);
        bytes.write(value);
        return this;
    }

    public ByteWriter writeInt32(int value) {
        bytes.write(value >>> 24);
        bytes.write(value >>> 16);
        bytes.write(value >>> 8);
        bytes.write(value);
        return this;
    }

    public ByteWriter writeInt64(long value) {
        writeInt32((int) (value >>> 32));
        writeInt32((int) value);
        return this;
    }

    public ByteWriter writeUuid(UUID value) {
        writeInt64(value.getMostSignificantBits());
        writeInt64(value.getLeastSignificantBits());
        return this;
    }

    public ByteWriter writeUnsignedVarint(int value) {
        while ((value & ~0x7F) != 0) {
            bytes.write((value & 0x7F) | 0x80);
            value >>>= 7;
        }
        bytes.write(value);
        return this;
    }

    public ByteWriter writeCompactString(String value) {
        if (value == null) {
            throw new IllegalArgumentException("non-nullable compact string is null");
        }
        return writeCompactNullableString(value);
    }

    public ByteWriter writeCompactNullableString(String value) {
        if (value == null) {
            return writeUnsignedVarint(0);
        }
        byte[] utf8 = value.getBytes(StandardCharsets.UTF_8);
        writeUnsignedVarint(utf8.length + 1);
        bytes.writeBytes(utf8);
        return this;
    }

    public ByteWriter writeArrayLength(int length) {
        return writeInt32(length);
    }

    public ByteWriter writeCompactArrayLength(int length) {
        return writeUnsignedVarint(length + 1);
    }

    public ByteWriter writeCompactInt32Array(List<Integer> values) {
        writeCompactArrayLength(values.size());
        for (int value : values) {
            writeInt32(value);
        }
        return this;
    }

    public ByteWriter writeEmptyTaggedFields() {
        return writeUnsignedVarint(0);
    }

    public ByteWriter writeBytes(byte[] value) {
        bytes.writeBytes(value);
        return this;
    }

    public byte[] toByteArray() {
        return bytes.toByteArray();
    }
}
