package io.minikafka.protocol;

import java.util.Arrays;
import java.util.Optional;

public enum ApiKey {
    API_VERSIONS((short) 18, (short) 0, (short) 4);

    private final short id;
    private final short minVersion;
    private final short maxVersion;

    ApiKey(short id, short minVersion, short maxVersion) {
        this.id = id;
        this.minVersion = minVersion;
        this.maxVersion = maxVersion;
    }

    public short id() {
        return id;
    }

    public short minVersion() {
        return minVersion;
    }

    public short maxVersion() {
        return maxVersion;
    }

    public boolean supports(short version) {
        return version >= minVersion && version <= maxVersion;
    }

    public static Optional<ApiKey> fromId(short id) {
        return Arrays.stream(values()).filter(key -> key.id == id).findFirst();
    }
}
