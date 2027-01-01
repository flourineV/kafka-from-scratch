package io.minikafka.protocol;

import java.io.ByteArrayOutputStream;

public final class ByteWriter {

    private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();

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

    public ByteWriter writeUnsignedVarint(int value) {
        while ((value & ~0x7F) != 0) {
            bytes.write((value & 0x7F) | 0x80);
            value >>>= 7;
        }
        bytes.write(value);
        return this;
    }

    public ByteWriter writeArrayLength(int length) {
        return writeInt32(length);
    }

    public ByteWriter writeCompactArrayLength(int length) {
        return writeUnsignedVarint(length + 1);
    }

    public ByteWriter writeEmptyTaggedFields() {
        return writeUnsignedVarint(0);
    }

    public byte[] toByteArray() {
        return bytes.toByteArray();
    }
}
