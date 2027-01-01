package io.minikafka.api;

import io.minikafka.protocol.ApiKey;
import io.minikafka.protocol.RequestHeader;

public final class RequestDispatcher {

    private RequestDispatcher() {
    }

    public static byte[] dispatch(RequestHeader header) {
        ApiKey apiKey = ApiKey.fromId(header.apiKey())
                .orElseThrow(() -> new IllegalArgumentException("unsupported api_key " + header.apiKey()));

        return switch (apiKey) {
            case API_VERSIONS -> ApiVersionsHandler.handle(header);
        };
    }
}
