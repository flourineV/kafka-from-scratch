package io.minikafka.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import io.minikafka.protocol.RequestHeader;
import java.nio.ByteBuffer;
import org.apache.kafka.common.message.ApiVersionsResponseData;
import org.apache.kafka.common.message.ApiVersionsResponseData.ApiVersion;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.ByteBufferAccessor;
import org.apache.kafka.common.protocol.Errors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ApiVersionsHandlerTest {

    @ParameterizedTest
    @ValueSource(shorts = {0, 1, 2, 3, 4})
    void responseIsParsedByRealKafkaClient(short version) {
        ByteBuffer body = ByteBuffer.wrap(ApiVersionsHandler.handle(header(version)));

        ApiVersionsResponseData response = new ApiVersionsResponseData(new ByteBufferAccessor(body), version);

        assertEquals(0, body.remaining(), "every byte must be consumed");
        assertEquals(Errors.NONE.code(), response.errorCode());
        assertApiVersionsAdvertised(response);
    }

    @Test
    void unsupportedVersionFallsBackToV0WithErrorCode() {
        ByteBuffer body = ByteBuffer.wrap(ApiVersionsHandler.handle(header((short) 99)));

        ApiVersionsResponseData response = new ApiVersionsResponseData(new ByteBufferAccessor(body), (short) 0);

        assertEquals(0, body.remaining());
        assertEquals(Errors.UNSUPPORTED_VERSION.code(), response.errorCode());
        assertApiVersionsAdvertised(response);
    }

    private static void assertApiVersionsAdvertised(ApiVersionsResponseData response) {
        ApiVersion apiVersions = response.apiKeys().find(ApiKeys.API_VERSIONS.id);
        assertNotNull(apiVersions);
        assertEquals(0, apiVersions.minVersion());
        assertEquals(4, apiVersions.maxVersion());

        ApiVersion metadata = response.apiKeys().find(ApiKeys.METADATA.id);
        assertNotNull(metadata);
        assertEquals(12, metadata.minVersion());
        assertEquals(13, metadata.maxVersion());
    }

    private static RequestHeader header(short version) {
        return new RequestHeader((short) 18, version, 1, "test");
    }
}
