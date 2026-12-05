package com.company.paimon.gateway.metadata;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

final class MetadataCache {

    private final int maxSize;
    private final Duration ttl;
    private final Clock clock;
    private final Map<Object, Entry<?>> entries = new HashMap<>();

    MetadataCache(int maxSize, Duration ttl, Clock clock) {
        this.ttl = Objects.requireNonNull(ttl, "ttl");
        if (maxSize < 1) {
            throw new IllegalArgumentException("maxSize must be positive");
        }
        if (this.ttl.isNegative() || this.ttl.isZero()) {
            throw new IllegalArgumentException("ttl must be positive");
        }
        this.maxSize = maxSize;
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    synchronized <T> List<T> getOrLoad(Object key, Supplier<List<T>> loader) {
        Instant now = clock.instant();
        entries.entrySet().removeIf(entry -> !entry.getValue().expiresAt().isAfter(now));
        Entry<?> cached = entries.get(key);
        if (cached != null) {
            return (List<T>) cached.value();
        }
        if (entries.size() == maxSize) {
            entries.entrySet().stream()
                    .min(Comparator.comparing(entry -> entry.getValue().createdAt()))
                    .ifPresent(entry -> entries.remove(entry.getKey()));
        }
        List<T> value = List.copyOf(loader.get());
        entries.put(key, new Entry<>(value, now, now.plus(ttl)));
        return value;
    }

    private record Entry<T>(List<T> value, Instant createdAt, Instant expiresAt) {
    }
}
