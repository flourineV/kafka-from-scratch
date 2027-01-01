package io.minikafka.protocol;

public enum ErrorCode {
    NONE((short) 0),
    UNKNOWN_TOPIC_OR_PARTITION((short) 3),
    INVALID_TOPIC_EXCEPTION((short) 17),
    UNSUPPORTED_VERSION((short) 35),
    TOPIC_ALREADY_EXISTS((short) 36),
    INVALID_PARTITIONS((short) 37),
    INVALID_REPLICATION_FACTOR((short) 38),
    INVALID_CONFIG((short) 40),
    INVALID_REQUEST((short) 42),
    UNKNOWN_TOPIC_ID((short) 100);

    private final short code;

    ErrorCode(short code) {
        this.code = code;
    }

    public short code() {
        return code;
    }
}
