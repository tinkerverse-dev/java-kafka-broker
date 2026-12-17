package dev.tinkerverse.kafka;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;

public final class TestRunner {
    private TestRunner() {}

    private static void deleteTree(Path root) throws IOException {
        if (!Files.exists(root)) return;
        try (var stream = Files.walk(root)) {
            stream.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {}
            });
        }
    }

    private static void testSegmentRollingCrcAndRecovery() throws Exception {
        Path tmp = Files.createTempDirectory("java_kafka_seg_");
        try {
            try (SegmentLog log = new SegmentLog(tmp, 128L)) {
                for (int i = 0; i < 12; i++) {
                    long off = log.append(
                        ("k" + i).getBytes(StandardCharsets.UTF_8),
                        ("payload-value-" + i).getBytes(StandardCharsets.UTF_8)
                    );
                    assert off == i;
                }
                assert log.segmentCount() >= 3 : "expected multiple rolled segments";
            }

            try (SegmentLog recovered = new SegmentLog(tmp, 128L)) {
                assert recovered.endOffset() == 12L;
                List<SegmentLog.LogRecord> batch = recovered.readFrom(5L, 20);
                assert batch.size() == 7;
                assert batch.get(0).offset() == 5L;
                assert new String(batch.get(0).value(), StandardCharsets.UTF_8).equals("payload-value-5");
            }

            // Flip 1 byte in first segment log and assert CRC32 detects corruption
            Path firstLog = tmp.resolve("00000000000000000000.log");
            byte[] raw = Files.readAllBytes(firstLog);
            raw[25] ^= 0x5A;
            Files.write(firstLog, raw);

            boolean caught = false;
            try (SegmentLog bad = new SegmentLog(tmp, 128L)) {
                System.err.println("Unexpectedly loaded corrupted log: " + bad.endOffset());
            } catch (SegmentLog.CorruptLogException expected) {
                caught = true;
            }
            assert caught : "CRC32 corruption must be rejected on recovery";
        } finally {
            deleteTree(tmp);
        }
    }

    private static void testNioTcpBrokerPartitioningAndRestartRecovery() throws Exception {
        Path tmp = Files.createTempDirectory("java_kafka_srv_");
        try {
            TopicManager.ProduceResult r0;
            TopicManager.ProduceResult r1;
            try (TopicManager tm = new TopicManager(tmp, 256L);
                 KafkaBrokerServer srv = new KafkaBrokerServer("127.0.0.1", 0, tm, new OffsetStore(tmp));
                 KafkaClient client = new KafkaClient("127.0.0.1", srv.port())) {
                int parts = client.ensureTopic("orders", 3);
                assert parts == 3;

                r0 = client.produce("orders", "acct-77".getBytes(StandardCharsets.UTF_8), "order-A".getBytes(StandardCharsets.UTF_8));
                r1 = client.produce("orders", "acct-77".getBytes(StandardCharsets.UTF_8), "order-B".getBytes(StandardCharsets.UTF_8));
                assert r0.partition() == r1.partition() : "same key must hash to identical partition";
                assert r0.offset() == 0L && r1.offset() == 1L;

                client.commitOffset("billing-cg", "orders", r0.partition(), 2L);
            }

            // Restart fresh broker against same dataDir and verify TCP recovery
            try (TopicManager tm2 = new TopicManager(tmp, 256L);
                 KafkaBrokerServer srv2 = new KafkaBrokerServer("127.0.0.1", 0, tm2, new OffsetStore(tmp));
                 KafkaClient client2 = new KafkaClient("127.0.0.1", srv2.port())) {
                long committed = client2.fetchOffset("billing-cg", "orders", r0.partition());
                assert committed == 2L;

                List<SegmentLog.LogRecord> fetched = client2.fetch("orders", r0.partition(), 0L, 10);
                assert fetched.size() == 2;
                assert new String(fetched.get(1).value(), StandardCharsets.UTF_8).equals("order-B");
            }
        } finally {
            deleteTree(tmp);
        }
    }

    public static void main(String[] args) throws Exception {
        testSegmentRollingCrcAndRecovery();
        testNioTcpBrokerPartitioningAndRestartRecovery();
        System.out.println("java-kafka-broker: 2/2 distributed log suites passed");
    }
}
