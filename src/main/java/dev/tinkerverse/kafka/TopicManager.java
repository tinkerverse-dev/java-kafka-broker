package dev.tinkerverse.kafka;

import java.io.Closeable;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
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

    private static void validateTopicName(String topic) {
        if (topic == null || topic.isEmpty() || topic.length() > 249) {
            throw new IllegalArgumentException("Invalid topic name length");
        }
        if (topic.equals(".") || topic.equals("..") || topic.startsWith("__") || topic.contains("..")) {
            throw new IllegalArgumentException("Illegal or reserved topic name: " + topic);
        }
        for (int i = 0; i < topic.length(); i++) {
            char c = topic.charAt(i);
            boolean ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
                || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-';
            if (!ok) {
                throw new IllegalArgumentException("Illegal character in topic name: " + topic);
            }
        }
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
        validateTopicName(topic);
        if (numPartitions <= 0 || numPartitions > 256) {
            throw new IllegalArgumentException("Invalid partition count: " + numPartitions);
        }
        TopicState existing = topics.get(topic);
        if (existing != null) {
            return existing.partitions.size();
        }
        TopicState state = new TopicState();
        for (int p = 0; p < numPartitions; p++) {
            Path pdir = dataDir.resolve(topic).resolve("partition-" + p);
            state.partitions.add(new SegmentLog(pdir, maxSegmentBytes));
        }
        topics.put(topic, state);
        return numPartitions;
    }

    public int partitionCount(String topic) {
        if (topic == null) return -1;
        TopicState state = topics.get(topic);
        return (state == null) ? -1 : state.partitions.size();
    }

    public long endOffset(String topic, int partition) {
        TopicState state = topics.get(topic);
        if (state == null || partition < 0 || partition >= state.partitions.size()) {
            return 0L;
        }
        return state.partitions.get(partition).endOffset();
    }

    public Map<String, List<Long>> listTopics() {
        Map<String, List<Long>> res = new TreeMap<>();
        for (var e : topics.entrySet()) {
            List<Long> ends = new ArrayList<>(e.getValue().partitions.size());
            for (SegmentLog seg : e.getValue().partitions) {
                ends.add(seg.endOffset());
            }
            res.put(e.getKey(), ends);
        }
        return res;
    }

    public ProduceResult produce(String topic, byte[] key, byte[] value) throws IOException {
        validateTopicName(topic);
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
        validateTopicName(topic);
        TopicState state = topics.get(topic);
        if (state == null) {
            throw new IOException("Unknown topic: " + topic);
        }
        if (partition < 0 || partition >= state.partitions.size()) {
            throw new IOException("Invalid partition " + partition + " for topic " + topic);
        }
        if (offset < 0L) {
            throw new IOException("Offset must be >= 0");
        }
        if (maxRecords < 0) {
            throw new IOException("maxRecords must be >= 0");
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
