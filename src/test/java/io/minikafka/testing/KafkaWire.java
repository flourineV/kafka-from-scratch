package io.minikafka.testing;

import java.nio.ByteBuffer;
import org.apache.kafka.common.requests.AbstractRequest;
import org.apache.kafka.common.requests.RequestHeader;

public final class KafkaWire {

    public static final String CLIENT_ID = "test-client";

    private KafkaWire() {
    }

    public static ByteBuffer serialize(AbstractRequest request, int correlationId) {
        RequestHeader header = new RequestHeader(request.apiKey(), request.version(), CLIENT_ID, correlationId);
        return request.serializeWithHeader(header);
    }
}
