package io.minikafka.protocol;

public record RequestHeader(short apiKey, short apiVersion, int correlationId, String clientId) {

    public static final int MIN_SIZE = 2 + 2 + 4;

    public static RequestHeader parse(ByteReader reader) {
        if (reader.remaining() < MIN_SIZE) {
            throw new IllegalArgumentException(
                    "request header needs at least " + MIN_SIZE + " bytes, got " + reader.remaining());
        }
        short apiKey = reader.readInt16();
        short apiVersion = reader.readInt16();
        int correlationId = reader.readInt32();
        String clientId = reader.remaining() >= Short.BYTES ? reader.readNullableString() : null;

        boolean flexible = ApiKey.fromId(apiKey).map(key -> key.isFlexible(apiVersion)).orElse(false);
        if (flexible) {
            reader.skipTaggedFields();
        }
        return new RequestHeader(apiKey, apiVersion, correlationId, clientId);
    }
}
