package dev.tinkerverse.kafka;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

public final class OffsetStore {
    public static final long UNCOMMITTED_OFFSET = -1L;

    private final Path filePath;
    private final Map<String, Long> offsets = new ConcurrentHashMap<>();

    public OffsetStore(Path dataDir) throws IOException {
        Files.createDirectories(dataDir);
        this.filePath = dataDir.resolve("__consumer_offsets.dat");
        load();
    }

    private static void validateToken(String label, String val) {
        if (val == null || val.isEmpty()) {
            throw new IllegalArgumentException(label + " must not be empty");
        }
        for (int i = 0; i < val.length(); i++) {
            char c = val.charAt(i);
            if (c == '\t' || c == '\n' || c == '\r') {
                throw new IllegalArgumentException(label + " contains illegal control character");
            }
        }
    }

    private static String makeKey(String group, String topic, int partition) {
        return group + "\t" + topic + "\t" + partition;
    }

    private void load() throws IOException {
        if (!Files.exists(filePath)) {
            return;
        }
        for (String line : Files.readAllLines(filePath, StandardCharsets.UTF_8)) {
            if (line.isEmpty()) continue;
            String[] parts = line.split("\t", -1);
            if (parts.length == 4 && !parts[0].isEmpty() && !parts[1].isEmpty()) {
                offsets.put(makeKey(parts[0], parts[1], Integer.parseInt(parts[2])), Long.parseLong(parts[3]));
            }
        }
    }

    private void flushAtomically() throws IOException {
        StringBuilder sb = new StringBuilder();
        for (var entry : offsets.entrySet()) {
            sb.append(entry.getKey()).append('\t').append(entry.getValue()).append('\n');
        }
        Path tmp = filePath.resolveSibling("__consumer_offsets.tmp");
        Files.writeString(tmp, sb.toString(), StandardCharsets.UTF_8);
        try {
            Files.move(tmp, filePath, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(tmp, filePath, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    public synchronized void commit(String group, String topic, int partition, long offset) throws IOException {
        validateToken("group", group);
        validateToken("topic", topic);
        if (partition < 0) {
            throw new IllegalArgumentException("partition must be >= 0");
        }
        if (offset < 0L) {
            throw new IllegalArgumentException("offset must be >= 0");
        }
        offsets.put(makeKey(group, topic, partition), offset);
        flushAtomically();
    }

    public long fetch(String group, String topic, int partition) {
        validateToken("group", group);
        validateToken("topic", topic);
        if (partition < 0) {
            throw new IllegalArgumentException("partition must be >= 0");
        }
        return offsets.getOrDefault(makeKey(group, topic, partition), UNCOMMITTED_OFFSET);
    }

    public synchronized Map<Integer, Long> fetchTopicOffsets(String group, String topic) {
        validateToken("group", group);
        validateToken("topic", topic);
        String prefix = group + "\t" + topic + "\t";
        Map<Integer, Long> res = new TreeMap<>();
        for (var entry : offsets.entrySet()) {
            if (entry.getKey().startsWith(prefix)) {
                int part = Integer.parseInt(entry.getKey().substring(prefix.length()));
                res.put(part, entry.getValue());
            }
        }
        return res;
    }

    public synchronized void reset(String group, String topic, int partition) throws IOException {
        validateToken("group", group);
        validateToken("topic", topic);
        if (partition < 0) {
            throw new IllegalArgumentException("partition must be >= 0");
        }
        offsets.remove(makeKey(group, topic, partition));
        flushAtomically();
    }
}
