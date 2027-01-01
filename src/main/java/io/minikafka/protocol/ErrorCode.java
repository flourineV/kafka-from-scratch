package io.minikafka.protocol;

public enum ErrorCode {
    NONE((short) 0),
    UNKNOWN_TOPIC_OR_PARTITION((short) 3),
    UNSUPPORTED_VERSION((short) 35),
    UNKNOWN_TOPIC_ID((short) 100);

    private final short code;

    ErrorCode(short code) {
        this.code = code;
    }

    public short code() {
        return code;
    }
}
