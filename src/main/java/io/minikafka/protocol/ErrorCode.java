package io.minikafka.protocol;

public enum ErrorCode {
    NONE((short) 0),
    UNSUPPORTED_VERSION((short) 35);

    private final short code;

    ErrorCode(short code) {
        this.code = code;
    }

    public short code() {
        return code;
    }
}
