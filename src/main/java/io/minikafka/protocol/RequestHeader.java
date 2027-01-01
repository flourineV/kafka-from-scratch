package io.minikafka.protocol;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

public record RequestHeader(short apiKey, short apiVersion, int correlationId, String clientId) {

    public static final int MIN_SIZE = 2 + 2 + 4;

    public static RequestHeader parse(ByteBuffer buf) {
        if (buf.remaining() < MIN_SIZE) {
            throw new IllegalArgumentException(
                    "request header needs at least " + MIN_SIZE + " bytes, got " + buf.remaining());
        }
        short apiKey = buf.getShort();
        short apiVersion = buf.getShort();
        int correlationId = buf.getInt();
        String clientId = readNullableString(buf);
        return new RequestHeader(apiKey, apiVersion, correlationId, clientId);
    }

    private static String readNullableString(ByteBuffer buf) {
        if (buf.remaining() < 2) {
            return null;
        }
        short length = buf.getShort();
        if (length == -1) {
            return null;
        }
        if (length < 0 || length > buf.remaining()) {
            throw new IllegalArgumentException(
                    "invalid client_id length " + length + ", remaining " + buf.remaining());
        }
        byte[] bytes = new byte[length];
        buf.get(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }
}
