package io.minikafka.protocol;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.minikafka.testing.KafkaWire;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.apache.kafka.common.requests.ApiVersionsRequest;
import org.apache.kafka.common.requests.MetadataRequest;
import org.junit.jupiter.api.Test;

class RequestHeaderTest {

    @Test
    void parsesNonFlexibleHeaderWithClientId() {
        byte[] clientId = "my-client".getBytes(StandardCharsets.UTF_8);
        ByteBuffer buf = ByteBuffer.allocate(8 + 2 + clientId.length);
        buf.putShort((short) 18).putShort((short) 2).putInt(12345);
        buf.putShort((short) clientId.length).put(clientId);
        buf.flip();

        RequestHeader header = RequestHeader.parse(new ByteReader(buf));

        assertEquals(18, header.apiKey());
        assertEquals(2, header.apiVersion());
        assertEquals(12345, header.correlationId());
        assertEquals("my-client", header.clientId());
    }

    @Test
    void parsesRealFlexibleApiVersionsHeader() {
        ByteBuffer buf = KafkaWire.serialize(new ApiVersionsRequest.Builder().build((short) 4), 42);

        RequestHeader header = RequestHeader.parse(new ByteReader(buf));

        assertEquals(18, header.apiKey());
        assertEquals(4, header.apiVersion());
        assertEquals(42, header.correlationId());
        assertEquals(KafkaWire.CLIENT_ID, header.clientId());
    }

    @Test
    void flexibleHeaderLeavesReaderAtStartOfBody() {
        MetadataRequest request = new MetadataRequest.Builder(List.of("orders"), false).build((short) 13);
        ByteBuffer withHeader = KafkaWire.serialize(request, 7);
        int bodySize = request.serialize().remaining();

        ByteReader reader = new ByteReader(withHeader);
        RequestHeader.parse(reader);

        assertEquals(bodySize, reader.remaining());
    }

    @Test
    void nullClientId() {
        ByteBuffer buf = ByteBuffer.allocate(10).putShort((short) 18).putShort((short) 0).putInt(7).putShort((short) -1);
        buf.flip();
        assertNull(RequestHeader.parse(new ByteReader(buf)).clientId());
    }

    @Test
    void headerV0WithoutClientId() {
        ByteBuffer buf = ByteBuffer.allocate(8).putShort((short) 18).putShort((short) 0).putInt(7);
        buf.flip();
        RequestHeader header = RequestHeader.parse(new ByteReader(buf));
        assertEquals(7, header.correlationId());
        assertNull(header.clientId());
    }

    @Test
    void rejectsTooShort() {
        assertThrows(IllegalArgumentException.class, () -> RequestHeader.parse(new ByteReader(ByteBuffer.allocate(7))));
    }

    @Test
    void rejectsClientIdLongerThanBuffer() {
        ByteBuffer buf = ByteBuffer.allocate(10).putShort((short) 18).putShort((short) 0).putInt(7).putShort((short) 50);
        buf.flip();
        assertThrows(IllegalArgumentException.class, () -> RequestHeader.parse(new ByteReader(buf)));
    }

    @Test
    void rejectsFlexibleHeaderWithoutTaggedFields() {
        ByteBuffer buf = ByteBuffer.allocate(10).putShort((short) 18).putShort((short) 4).putInt(7).putShort((short) -1);
        buf.flip();
        assertThrows(IllegalArgumentException.class, () -> RequestHeader.parse(new ByteReader(buf)));
    }
}
