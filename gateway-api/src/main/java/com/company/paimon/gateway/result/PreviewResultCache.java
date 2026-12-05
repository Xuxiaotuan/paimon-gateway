package com.company.paimon.gateway.result;

import org.springframework.stereotype.Component;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

@Component
public final class PreviewResultCache {

    public static final int MAX_ENTRY_BYTES = 512 * 1024;
    private static final int MAX_ENTRIES = 64;
    private static final Duration TTL = Duration.ofMinutes(10);

    private record Entry(byte[] bytes, Instant expiresAt) {
    }

    private final Map<Path, Entry> entries = Collections.synchronizedMap(
            new LinkedHashMap<>(MAX_ENTRIES, 0.75f, true) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<Path, Entry> eldest) {
                    return size() > MAX_ENTRIES;
                }
            });

    public void put(Path path, byte[] bytes) {
        if (path == null || bytes == null || bytes.length == 0 || bytes.length > MAX_ENTRY_BYTES) {
            return;
        }
        entries.put(path.toAbsolutePath().normalize(), new Entry(bytes, Instant.now().plus(TTL)));
    }

    public byte[] get(Path path) {
        if (path == null) {
            return null;
        }
        Path key = path.toAbsolutePath().normalize();
        Entry entry = entries.get(key);
        if (entry == null) {
            return null;
        }
        if (Instant.now().isAfter(entry.expiresAt())) {
            entries.remove(key);
            return null;
        }
        return entry.bytes();
    }
}
