package io.minikafka.api;

import io.minikafka.protocol.ApiKey;
import io.minikafka.protocol.ByteReader;
import io.minikafka.protocol.ByteWriter;
import io.minikafka.protocol.RequestHeader;

public final class RequestDispatcher {

    private final MetadataHandler metadataHandler;
    private final CreateTopicsHandler createTopicsHandler;

    public RequestDispatcher(MetadataHandler metadataHandler, CreateTopicsHandler createTopicsHandler) {
        this.metadataHandler = metadataHandler;
        this.createTopicsHandler = createTopicsHandler;
    }

    public byte[] dispatch(RequestHeader header, ByteReader body) {
        ApiKey apiKey = ApiKey.fromId(header.apiKey())
                .orElseThrow(() -> new IllegalArgumentException("unsupported api_key " + header.apiKey()));
        short version = header.apiVersion();
        if (apiKey != ApiKey.API_VERSIONS && !apiKey.supports(version)) {
            throw new IllegalArgumentException("unsupported version " + version + " for " + apiKey);
        }

        byte[] responseBody = switch (apiKey) {
            case API_VERSIONS -> ApiVersionsHandler.handle(header);
            case METADATA -> metadataHandler.handle(version, body);
            case CREATE_TOPICS -> createTopicsHandler.handle(version, body);
        };

        ByteWriter response = new ByteWriter().writeInt32(header.correlationId());
        if (apiKey.responseHeaderVersion(version) >= 1) {
            response.writeEmptyTaggedFields();
        }
        return response.writeBytes(responseBody).toByteArray();
    }
}
