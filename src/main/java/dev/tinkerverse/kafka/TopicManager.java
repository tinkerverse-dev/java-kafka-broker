package dev.tinkerverse.kafka;

import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

public final class TopicManager implements Closeable {
    public record ProduceResult(int partition, long offset) {}

    private static final class TopicState implements Closeable {
        final List<SegmentLog> partitions = new ArrayList<>();
        final AtomicInteger rrCounter = new AtomicInteger(0);

        @Override
        public void close() throws IOException {
            for (SegmentLog seg : partitions) {
                seg.close();
            }
        }
    }

    private final Path dataDir;
    private final long maxSegmentBytes;
    private final Map<String, TopicState> topics = new ConcurrentHashMap<>();

    public TopicManager(Path dataDir, long maxSegmentBytes) throws IOException {
        this.dataDir = dataDir;
        this.maxSegmentBytes = maxSegmentBytes;
        Files.createDirectories(dataDir);
        loadExistingTopics();
    }

    private void loadExistingTopics() throws IOException {
        try (var stream = Files.list(dataDir)) {
            for (Path p : stream.toList()) {
                if (!Files.isDirectory(p)) continue;
                String topic = p.getFileName().toString();
                if (topic.startsWith("__")) continue;
                int count = 0;
                try (var parts = Files.list(p)) {
                    for (Path sub : parts.toList()) {
                        if (Files.isDirectory(sub) && sub.getFileName().toString().startsWith("partition-")) {
                            count++;
                        }
                    }
                }
                if (count > 0) {
                    ensureTopic(topic, count);
                }
            }
        }
    }

    public synchronized int ensureTopic(String topic, int numPartitions) throws IOException {
        TopicState existing = topics.get(topic);
        if (existing != null) {
            return existing.partitions.size();
        }
        int parts = Math.max(1, numPartitions);
        TopicState state = new TopicState();
        for (int p = 0; p < parts; p++) {
            Path pdir = dataDir.resolve(topic).resolve("partition-" + p);
            state.partitions.add(new SegmentLog(pdir, maxSegmentBytes));
        }
        topics.put(topic, state);
        return parts;
    }

    public ProduceResult produce(String topic, byte[] key, byte[] value) throws IOException {
        ensureTopic(topic, 3);
        TopicState state = topics.get(topic);
        int partCount = state.partitions.size();
        int partIdx;
        if (key != null && key.length > 0) {
            int hash = fnv1a(key) & 0x7FFFFFFF;
            partIdx = hash % partCount;
        } else {
            partIdx = (state.rrCounter.getAndIncrement() & 0x7FFFFFFF) % partCount;
        }
        long offset = state.partitions.get(partIdx).append(key, value);
        return new ProduceResult(partIdx, offset);
    }

    public List<SegmentLog.LogRecord> fetch(String topic, int partition, long offset, int maxRecords) throws IOException {
        TopicState state = topics.get(topic);
        if (state == null || partition < 0 || partition >= state.partitions.size()) {
            return List.of();
        }
        return state.partitions.get(partition).readFrom(offset, maxRecords);
    }

    private static int fnv1a(byte[] data) {
        int h = 0x811C9DC5;
        for (byte b : data) {
            h ^= (b & 0xFF);
            h *= 0x01000193;
        }
        return h;
    }

    @Override
    public synchronized void close() throws IOException {
        for (TopicState t : topics.values()) {
            t.close();
        }
        topics.clear();
    }
}
