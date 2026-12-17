package dev.tinkerverse.kafka;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public final class OffsetStore {
    private final Path filePath;
    private final Map<String, Long> offsets = new ConcurrentHashMap<>();

    public OffsetStore(Path dataDir) throws IOException {
        Files.createDirectories(dataDir);
        this.filePath = dataDir.resolve("__consumer_offsets.dat");
        load();
    }

    private static String makeKey(String group, String topic, int partition) {
        return group + "\t" + topic + "\t" + partition;
    }

    private void load() throws IOException {
        if (!Files.exists(filePath)) {
            return;
        }
        for (String line : Files.readAllLines(filePath, StandardCharsets.UTF_8)) {
            String trimmed = line.trim();
            if (trimmed.isEmpty()) continue;
            String[] parts = trimmed.split("\t");
            if (parts.length == 4) {
                offsets.put(makeKey(parts[0], parts[1], Integer.parseInt(parts[2])), Long.parseLong(parts[3]));
            }
        }
    }

    public synchronized void commit(String group, String topic, int partition, long offset) throws IOException {
        offsets.put(makeKey(group, topic, partition), offset);
        StringBuilder sb = new StringBuilder();
        for (var entry : offsets.entrySet()) {
            sb.append(entry.getKey()).append('\t').append(entry.getValue()).append('\n');
        }
        Path tmp = filePath.resolveSibling("__consumer_offsets.tmp");
        Files.writeString(tmp, sb.toString(), StandardCharsets.UTF_8);
        Files.move(tmp, filePath, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }

    public long fetch(String group, String topic, int partition) {
        return offsets.getOrDefault(makeKey(group, topic, partition), 0L);
    }
}
