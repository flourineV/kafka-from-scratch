package io.minikafka.protocol;

import java.util.Arrays;
import java.util.Optional;

public enum ApiKey {
    METADATA((short) 3, (short) 12, (short) 13, (short) 9),
    API_VERSIONS((short) 18, (short) 0, (short) 4, (short) 3),
    CREATE_TOPICS((short) 19, (short) 5, (short) 7, (short) 5);

    private final short id;
    private final short minVersion;
    private final short maxVersion;
    private final short firstFlexibleVersion;

    ApiKey(short id, short minVersion, short maxVersion, short firstFlexibleVersion) {
        this.id = id;
        this.minVersion = minVersion;
        this.maxVersion = maxVersion;
        this.firstFlexibleVersion = firstFlexibleVersion;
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

    public boolean isFlexible(short version) {
        return version >= firstFlexibleVersion;
    }

    public short responseHeaderVersion(short version) {
        if (this == API_VERSIONS) {
            return 0;
        }
        return isFlexible(version) ? (short) 1 : (short) 0;
    }

    public static Optional<ApiKey> fromId(short id) {
        return Arrays.stream(values()).filter(key -> key.id == id).findFirst();
    }
}
