package io.minikafka.api;

import io.minikafka.protocol.ApiKey;
import io.minikafka.protocol.ByteWriter;
import io.minikafka.protocol.ErrorCode;
import io.minikafka.protocol.RequestHeader;

public final class ApiVersionsHandler {

    private static final short FIRST_FLEXIBLE_VERSION = 3;
    private static final short FIRST_VERSION_WITH_THROTTLE_TIME = 1;
    private static final short FALLBACK_VERSION = 0;
    private static final int THROTTLE_TIME_MS = 0;

    private ApiVersionsHandler() {
    }

    public static byte[] handle(RequestHeader header) {
        short version = header.apiVersion();
        if (!ApiKey.API_VERSIONS.supports(version)) {
            return encode(ErrorCode.UNSUPPORTED_VERSION, FALLBACK_VERSION);
        }
        return encode(ErrorCode.NONE, version);
    }

    static byte[] encode(ErrorCode error, short version) {
        boolean flexible = version >= FIRST_FLEXIBLE_VERSION;
        ApiKey[] supported = ApiKey.values();
        ByteWriter writer = new ByteWriter();

        writer.writeInt16(error.code());

        if (flexible) {
            writer.writeCompactArrayLength(supported.length);
        } else {
            writer.writeArrayLength(supported.length);
        }
        for (ApiKey apiKey : supported) {
            writer.writeInt16(apiKey.id())
                    .writeInt16(apiKey.minVersion())
                    .writeInt16(apiKey.maxVersion());
            if (flexible) {
                writer.writeEmptyTaggedFields();
            }
        }

        if (version >= FIRST_VERSION_WITH_THROTTLE_TIME) {
            writer.writeInt32(THROTTLE_TIME_MS);
        }
        if (flexible) {
            writer.writeEmptyTaggedFields();
        }
        return writer.toByteArray();
    }
}
