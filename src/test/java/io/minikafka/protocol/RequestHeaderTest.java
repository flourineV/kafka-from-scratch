package io.minikafka.protocol;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class RequestHeaderTest {

    @Test
    void parsesHeaderWithClientId() {
        byte[] clientId = "my-client".getBytes(StandardCharsets.UTF_8);
        ByteBuffer buf = ByteBuffer.allocate(8 + 2 + clientId.length);
        buf.putShort((short) 18).putShort((short) 4).putInt(12345);
        buf.putShort((short) clientId.length).put(clientId);
        buf.flip();

        RequestHeader header = RequestHeader.parse(buf);

        assertEquals(18, header.apiKey());
        assertEquals(4, header.apiVersion());
        assertEquals(12345, header.correlationId());
        assertEquals("my-client", header.clientId());
    }

    @Test
    void nullClientId() {
        ByteBuffer buf = ByteBuffer.allocate(10).putShort((short) 0).putShort((short) 0).putInt(7).putShort((short) -1);
        buf.flip();
        assertNull(RequestHeader.parse(buf).clientId());
    }

    @Test
    void headerV0WithoutClientId() {
        ByteBuffer buf = ByteBuffer.allocate(8).putShort((short) 0).putShort((short) 0).putInt(7);
        buf.flip();
        RequestHeader header = RequestHeader.parse(buf);
        assertEquals(7, header.correlationId());
        assertNull(header.clientId());
    }

    @Test
    void rejectsTooShort() {
        assertThrows(IllegalArgumentException.class, () -> RequestHeader.parse(ByteBuffer.allocate(7)));
    }

    @Test
    void rejectsClientIdLongerThanBuffer() {
        ByteBuffer buf = ByteBuffer.allocate(10).putShort((short) 0).putShort((short) 0).putInt(7).putShort((short) 50);
        buf.flip();
        assertThrows(IllegalArgumentException.class, () -> RequestHeader.parse(buf));
    }
}
