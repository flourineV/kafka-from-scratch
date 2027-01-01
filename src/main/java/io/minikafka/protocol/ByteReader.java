package io.minikafka.protocol;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

public final class ByteReader {

    private static final int MAX_VARINT_BYTES = 5;

    private final ByteBuffer buffer;

    public ByteReader(ByteBuffer buffer) {
        this.buffer = buffer;
    }

    public int remaining() {
        return buffer.remaining();
    }

    public byte readInt8() {
        require(Byte.BYTES);
        return buffer.get();
    }

    public boolean readBoolean() {
        return readInt8() != 0;
    }

    public short readInt16() {
        require(Short.BYTES);
        return buffer.getShort();
    }

    public int readInt32() {
        require(Integer.BYTES);
        return buffer.getInt();
    }

    public long readInt64() {
        require(Long.BYTES);
        return buffer.getLong();
    }

    public UUID readUuid() {
        return new UUID(readInt64(), readInt64());
    }

    public int readUnsignedVarint() {
        int value = 0;
        for (int i = 0; i < MAX_VARINT_BYTES; i++) {
            byte b = readInt8();
            value |= (b & 0x7F) << (7 * i);
            if ((b & 0x80) == 0) {
                return value;
            }
        }
        throw new IllegalArgumentException("varint is longer than " + MAX_VARINT_BYTES + " bytes");
    }

    public String readNullableString() {
        short length = readInt16();
        if (length == -1) {
            return null;
        }
        return readUtf8(length);
    }

    public String readCompactNullableString() {
        int length = readUnsignedVarint() - 1;
        if (length == -1) {
            return null;
        }
        return readUtf8(length);
    }

    public String readCompactString() {
        String value = readCompactNullableString();
        if (value == null) {
            throw new IllegalArgumentException("non-nullable compact string is null");
        }
        return value;
    }

    public int readCompactArrayLength() {
        int length = readUnsignedVarint() - 1;
        if (length < -1) {
            throw new IllegalArgumentException("invalid compact array length " + length);
        }
        return length;
    }

    public void skipTaggedFields() {
        int count = readUnsignedVarint();
        for (int i = 0; i < count; i++) {
            readUnsignedVarint();
            int size = readUnsignedVarint();
            skip(size);
        }
    }

    private void skip(int length) {
        require(length);
        buffer.position(buffer.position() + length);
    }

    private String readUtf8(int length) {
        require(length);
        byte[] bytes = new byte[length];
        buffer.get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private void require(int length) {
        if (length < 0 || length > buffer.remaining()) {
            throw new IllegalArgumentException(
                    "need " + length + " bytes but only " + buffer.remaining() + " remaining");
        }
    }
}
