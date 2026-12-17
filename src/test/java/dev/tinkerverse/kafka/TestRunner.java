package dev.tinkerverse.kafka;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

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

    private static void testProtocolUnitRoundTrip() throws Exception {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(baos);
        Protocol.writeString(dos, "orders-utf8-\u00E9");
        Protocol.writeString(dos, null);
        Protocol.writeBytes(dos, new byte[]{1, 2, 3, 4});
        Protocol.writeBytes(dos, null);
        dos.flush();

        DataInputStream dis = new DataInputStream(new ByteArrayInputStream(baos.toByteArray()));
        assert Protocol.readString(dis).equals("orders-utf8-\u00E9");
        assert Protocol.readString(dis).isEmpty();
        byte[] b = Protocol.readBytes(dis);
        assert b.length == 4 && b[3] == 4;
        assert Protocol.readBytes(dis).length == 0;

        ByteBuffer neg = ByteBuffer.allocate(4).putInt(-42);
        boolean rejectedNeg = false;
        try {
            Protocol.readString(new DataInputStream(new ByteArrayInputStream(neg.array())));
        } catch (IOException expected) {
            rejectedNeg = true;
        }
        assert rejectedNeg : "Negative field length must be rejected";

        ByteBuffer trunc = ByteBuffer.allocate(6).putInt(10).put((byte) 'a').put((byte) 'b');
        boolean caughtEof = false;
        try {
            Protocol.readString(new DataInputStream(new ByteArrayInputStream(trunc.array())));
        } catch (EOFException expected) {
            caughtEof = true;
        }
        assert caughtEof : "Truncated field must throw EOFException";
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
                assert recovered.readFrom(99L, 5).isEmpty();
                assert recovered.readFrom(0L, 0).isEmpty();
            }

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

    private static void testOffsetStoreAndConsumerGroups() throws Exception {
        Path tmp = Files.createTempDirectory("java_kafka_cg_");
        try {
            try (TopicManager tm = new TopicManager(tmp, 512L);
                 KafkaBrokerServer srv = new KafkaBrokerServer("127.0.0.1", 0, tm, new OffsetStore(tmp));
                 KafkaClient client = new KafkaClient("127.0.0.1", srv.port())) {
                assert client.ensureTopic("events", 6) == 6;

                assert client.fetchOffset("analytics", "events", 0) == OffsetStore.UNCOMMITTED_OFFSET;
                client.commitOffset("analytics", "events", 0, 0L);
                assert client.fetchOffset("analytics", "events", 0) == 0L;

                for (int i = 0; i < 6; i++) {
                    client.produce("events", new byte[0], ("ev-" + i).getBytes(StandardCharsets.UTF_8));
                }

                var j1 = client.joinGroup("analytics", "events", "c-1");
                assert j1.generationId() == 1 && j1.assignedPartitions().size() == 6;

                var j2 = client.joinGroup("analytics", "events", "c-2");
                assert j2.generationId() == 2 && j2.assignedPartitions().size() == 3;

                var j3 = client.joinGroup("analytics", "events", "c-3");
                assert j3.generationId() == 3 && j3.assignedPartitions().size() == 2;

                client.commitOffset("analytics", "events", 0, 1L);
                client.commitOffset("analytics", "events", 1, 1L);

                var desc = client.describeGroup("analytics");
                assert desc.generationId() == 3;
                assert desc.assignments().size() == 3;
                Set<Integer> covered = new HashSet<>();
                for (var plist : desc.assignments().values()) {
                    assert plist.size() == 2;
                    covered.addAll(plist);
                }
                assert covered.size() == 6 : "All 6 partitions must be assigned uniquely";
                assert desc.progress().size() == 6;
                assert desc.progress().get(0).committedOffset() == 1L && desc.progress().get(0).lag() == 0L;
                assert desc.progress().get(2).committedOffset() == -1L && desc.progress().get(2).lag() == 1L;

                int genAfterLeave = client.leaveGroup("analytics", "c-2");
                assert genAfterLeave == 4;
                var desc2 = client.describeGroup("analytics");
                assert desc2.assignments().size() == 2;
                assert desc2.assignments().get("c-1").size() == 3;
                assert desc2.assignments().get("c-3").size() == 3;
            }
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

                Map<String, List<Long>> listed = client.listTopics();
                assert listed.containsKey("orders") && listed.get("orders").size() == 3;
                assert listed.get("orders").get(r0.partition()) == 2L;
            }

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

    private static void testMultiClientNioConcurrency() throws Exception {
        Path tmp = Files.createTempDirectory("java_kafka_conc_");
        ExecutorService pool = Executors.newFixedThreadPool(8);
        try (TopicManager tm = new TopicManager(tmp, 512L);
             KafkaBrokerServer srv = new KafkaBrokerServer("127.0.0.1", 0, tm, new OffsetStore(tmp))) {
            try (KafkaClient setup = new KafkaClient("127.0.0.1", srv.port())) {
                assert setup.ensureTopic("telemetry", 4) == 4;
            }

            final int port = srv.port();
            List<Callable<Integer>> tasks = new ArrayList<>();
            for (int p = 0; p < 4; p++) {
                final int producerId = p;
                tasks.add(() -> {
                    try (KafkaClient c = new KafkaClient("127.0.0.1", port)) {
                        for (int i = 0; i < 100; i++) {
                            byte[] key = ("sensor-" + ((producerId * 100 + i) % 16)).getBytes(StandardCharsets.UTF_8);
                            byte[] val = ("p" + producerId + "-msg-" + i).getBytes(StandardCharsets.UTF_8);
                            var res = c.produce("telemetry", key, val);
                            assert res.partition() >= 0 && res.partition() < 4;
                            assert res.offset() >= 0L;
                        }
                    }
                    return 100;
                });
            }
            for (int r = 0; r < 4; r++) {
                final int part = r;
                tasks.add(() -> {
                    try (KafkaClient c = new KafkaClient("127.0.0.1", port)) {
                        long cursor = 0L;
                        for (int poll = 0; poll < 25; poll++) {
                            var recs = c.fetch("telemetry", part, cursor, 16);
                            if (!recs.isEmpty()) {
                                cursor = recs.get(recs.size() - 1).offset() + 1L;
                                c.commitOffset("conc-group", "telemetry", part, cursor);
                            } else {
                                Thread.sleep(2);
                            }
                        }
                    }
                    return 0;
                });
            }

            List<Future<Integer>> futures = pool.invokeAll(tasks);
            int totalProduced = 0;
            for (Future<Integer> f : futures) {
                totalProduced += f.get();
            }
            assert totalProduced == 400;

            try (KafkaClient verify = new KafkaClient("127.0.0.1", port)) {
                int totalStored = 0;
                for (int p = 0; p < 4; p++) {
                    var recs = verify.fetch("telemetry", p, 0L, 500);
                    for (int idx = 0; idx < recs.size(); idx++) {
                        assert recs.get(idx).offset() == idx : "Offsets must be strictly monotonic";
                    }
                    totalStored += recs.size();
                }
                assert totalStored == 400 : "Expected 400 total records, got " + totalStored;
            }
        } finally {
            pool.shutdownNow();
            deleteTree(tmp);
        }
    }

    private static void testMalformedFramesAndErrorHandling() throws Exception {
        Path tmp = Files.createTempDirectory("java_kafka_err_");
        try (TopicManager tm = new TopicManager(tmp, 256L);
             KafkaBrokerServer srv = new KafkaBrokerServer("127.0.0.1", 0, tm, new OffsetStore(tmp))) {
            int port = srv.port();

            try (Socket raw = new Socket("127.0.0.1", port)) {
                raw.setSoTimeout(3000);
                DataOutputStream out = new DataOutputStream(raw.getOutputStream());
                DataInputStream in = new DataInputStream(raw.getInputStream());

                out.writeInt(1);
                out.writeByte(0x7F);
                out.flush();
                int rlen = in.readInt();
                byte[] rbody = new byte[rlen];
                in.readFully(rbody);
                assert rbody[0] == 1 : "Unknown opcode must return status=1 error";

                out.writeInt(3);
                out.write(new byte[]{Protocol.OP_PRODUCE, 0, 1});
                out.flush();
                rlen = in.readInt();
                rbody = new byte[rlen];
                in.readFully(rbody);
                assert rbody[0] == 1 : "Truncated body must return status=1 error";

                out.writeInt(5);
                out.writeByte(Protocol.OP_PRODUCE);
                out.writeInt(-50);
                out.flush();
                rlen = in.readInt();
                rbody = new byte[rlen];
                in.readFully(rbody);
                assert rbody[0] == 1 : "Negative field length must return status=1 error";
            }

            for (int badLen : new int[]{0, -1, 999_999_999}) {
                try (Socket bad = new Socket("127.0.0.1", port)) {
                    bad.setSoTimeout(2000);
                    DataOutputStream out = new DataOutputStream(bad.getOutputStream());
                    out.writeInt(badLen);
                    out.flush();
                    int eof = bad.getInputStream().read();
                    assert eof == -1 : "Broker must close socket on invalid outer frame length " + badLen;
                }
            }

            try (Socket slow = new Socket("127.0.0.1", port)) {
                slow.setSoTimeout(3000);
                ByteArrayOutputStream payload = new ByteArrayOutputStream();
                DataOutputStream pdos = new DataOutputStream(payload);
                pdos.writeByte(Protocol.OP_METADATA);
                Protocol.writeString(pdos, "slow-topic");
                pdos.writeInt(2);
                pdos.flush();

                byte[] body = payload.toByteArray();
                ByteBuffer frame = Protocol.wrapFrame(body);
                OutputStream os = slow.getOutputStream();
                while (frame.hasRemaining()) {
                    os.write(frame.get());
                    os.flush();
                    Thread.sleep(1);
                }

                DataInputStream in = new DataInputStream(slow.getInputStream());
                int rlen = in.readInt();
                byte[] resp = new byte[rlen];
                in.readFully(resp);
                DataInputStream rdis = new DataInputStream(new ByteArrayInputStream(resp));
                assert rdis.readByte() == 0;
                assert rdis.readInt() == 2;
            }

            try (KafkaClient c = new KafkaClient("127.0.0.1", port)) {
                expectBrokerError(() -> c.fetch("does-not-exist", 0, 0L, 5));
                expectBrokerError(() -> c.fetch("slow-topic", 99, 0L, 5));
                expectBrokerError(() -> c.fetch("slow-topic", 0, -1L, 5));
                expectBrokerError(() -> c.commitOffset("g", "slow-topic", 0, -5L));
                expectBrokerError(() -> c.ensureTopic("../escape", 1));
                expectBrokerError(() -> c.ensureTopic(".", 1));
                expectBrokerError(() -> c.ensureTopic("..", 1));
                expectBrokerError(() -> c.ensureTopic("__reserved", 1));
                expectBrokerError(() -> c.joinGroup("g", "missing-topic", "m1"));
            }
        } finally {
            deleteTree(tmp);
        }
    }

    private interface IoAction {
        void run() throws IOException;
    }

    private static void expectBrokerError(IoAction action) {
        boolean failed = false;
        try {
            action.run();
        } catch (IOException expected) {
            failed = expected.getMessage() != null && expected.getMessage().startsWith("Broker error:");
        }
        assert failed : "Expected Broker error response";
    }

    private static void testBoundaryAndLargePayloads() throws Exception {
        Path tmp = Files.createTempDirectory("java_kafka_edge_");
        try (SegmentLog log = new SegmentLog(tmp, 64L)) {
            long o0 = log.append(new byte[0], new byte[0]);
            byte[] bigVal = new byte[256];
            for (int i = 0; i < bigVal.length; i++) bigVal[i] = (byte) (i & 0xFF);
            long o1 = log.append(null, bigVal);
            long o2 = log.append("k".getBytes(StandardCharsets.UTF_8), "v".getBytes(StandardCharsets.UTF_8));
            assert o0 == 0L && o1 == 1L && o2 == 2L;
            assert log.segmentCount() >= 2;

            var recs = log.readFrom(0L, 10);
            assert recs.size() == 3;
            assert recs.get(0).key().length == 0 && recs.get(0).value().length == 0;
            assert recs.get(1).value().length == 256 && recs.get(1).value()[200] == (byte) 200;
        } finally {
            deleteTree(tmp);
        }
    }

    private static void testBackpressureExcessMembersAndCorruptionGuards() throws Exception {
        Path tmp = Files.createTempDirectory("java_kafka_bp_");
        try {
            // 1. OffsetStore preserves spaces across reload and rejects negative partition on reset()
            OffsetStore os1 = new OffsetStore(tmp);
            os1.commit(" spaced-group ", "orders", 0, 77L);
            OffsetStore os2 = new OffsetStore(tmp);
            assert os2.fetch(" spaced-group ", "orders", 0) == 77L : "Group name with spaces must survive reload";
            boolean resetNegRejected = false;
            try {
                os2.reset("spaced", "orders", -1);
            } catch (IllegalArgumentException expected) {
                resetNegRejected = true;
            }
            assert resetNegRejected : "OffsetStore.reset must reject negative partition";

            // 2. Runtime SegmentLog.readFrom() rejects corrupted klen=-1 with CorruptLogException
            Path corrDir = tmp.resolve("corrupt-seg");
            try (SegmentLog seg = new SegmentLog(corrDir, 1024L)) {
                seg.append("k".getBytes(StandardCharsets.UTF_8), "v".getBytes(StandardCharsets.UTF_8));
                Path logFile = corrDir.resolve("00000000000000000000.log");
                byte[] raw = Files.readAllBytes(logFile);
                raw[16] = (byte) 0xFF;
                raw[17] = (byte) 0xFF;
                raw[18] = (byte) 0xFF;
                raw[19] = (byte) 0xFF;
                Files.write(logFile, raw);
                boolean caughtCorrupt = false;
                try {
                    seg.readFrom(0L, 1);
                } catch (SegmentLog.CorruptLogException expected) {
                    caughtCorrupt = true;
                }
                assert caughtCorrupt : "Runtime readFrom must throw CorruptLogException on negative klen";
            }

            // 3. ConsumerGroupCoordinator with members > partitions (4 members, 2 partitions) + multi-MiB OP_WRITE backpressure
            Path srvDir = tmp.resolve("srv-bp");
            try (TopicManager tm = new TopicManager(srvDir, 4L * 1024L * 1024L);
                 KafkaBrokerServer srv = new KafkaBrokerServer("127.0.0.1", 0, tm, new OffsetStore(srvDir));
                 KafkaClient client = new KafkaClient("127.0.0.1", srv.port())) {
                assert client.ensureTopic("narrow", 2) == 2;
                client.joinGroup("wide-cg", "narrow", "m1");
                client.joinGroup("wide-cg", "narrow", "m2");
                client.joinGroup("wide-cg", "narrow", "m3");
                client.joinGroup("wide-cg", "narrow", "m4");
                var desc = client.describeGroup("wide-cg");
                assert desc.assignments().size() == 4;
                assert desc.assignments().get("m1").equals(List.of(0));
                assert desc.assignments().get("m2").equals(List.of(1));
                assert desc.assignments().get("m3").isEmpty();
                assert desc.assignments().get("m4").isEmpty();

                client.leaveGroup("wide-cg", "m1");
                var descAfter = client.describeGroup("wide-cg");
                assert descAfter.assignments().size() == 3;
                assert descAfter.assignments().get("m2").equals(List.of(0));
                assert descAfter.assignments().get("m3").equals(List.of(1));
                assert descAfter.assignments().get("m4").isEmpty();

                // Produce 6 x 256 KiB payloads (~1.5 MiB) into one partition and read with constrained SO_RCVBUF
                byte[] fixedKey = "bp-key".getBytes(StandardCharsets.UTF_8);
                byte[] chunk = new byte[256 * 1024];
                for (int i = 0; i < chunk.length; i++) {
                    chunk[i] = (byte) ((i * 31 + 7) & 0xFF);
                }
                int targetPart = -1;
                for (int i = 0; i < 6; i++) {
                    chunk[0] = (byte) i;
                    var res = client.produce("narrow", fixedKey, chunk);
                    targetPart = res.partition();
                }

                try (Socket slowReader = new Socket("127.0.0.1", srv.port())) {
                    slowReader.setReceiveBufferSize(4096);
                    slowReader.setSoTimeout(10000);
                    ByteArrayOutputStream req = new ByteArrayOutputStream();
                    DataOutputStream rdos = new DataOutputStream(req);
                    rdos.writeByte(Protocol.OP_FETCH);
                    Protocol.writeString(rdos, "narrow");
                    rdos.writeInt(targetPart);
                    rdos.writeLong(0L);
                    rdos.writeInt(6);
                    rdos.flush();
                    byte[] payload = req.toByteArray();

                    DataOutputStream out = new DataOutputStream(slowReader.getOutputStream());
                    out.writeInt(payload.length);
                    out.write(payload);
                    out.flush();

                    DataInputStream in = new DataInputStream(slowReader.getInputStream());
                    int respLen = in.readInt();
                    assert respLen > 1_500_000 : "Expected multi-MiB response frame, got " + respLen;
                    byte[] respBuf = new byte[respLen];
                    int readSoFar = 0;
                    while (readSoFar < respLen) {
                        int want = Math.min(8192, respLen - readSoFar);
                        int n = in.read(respBuf, readSoFar, want);
                        assert n > 0 : "Unexpected EOF during backpressure read";
                        readSoFar += n;
                        if ((readSoFar % 262144) < 8192) {
                            Thread.sleep(2);
                        }
                    }

                    DataInputStream rdis = new DataInputStream(new ByteArrayInputStream(respBuf));
                    assert rdis.readByte() == 0;
                    int count = rdis.readInt();
                    assert count == 6 : "Expected 6 large records, got " + count;
                    for (int i = 0; i < 6; i++) {
                        assert rdis.readLong() == i;
                        rdis.readLong();
                        byte[] rk = Protocol.readBytes(rdis);
                        byte[] rv = Protocol.readBytes(rdis);
                        assert rk.length == fixedKey.length;
                        assert rv.length == 256 * 1024;
                        assert rv[0] == (byte) i;
                        assert rv[rv.length - 1] == chunk[chunk.length - 1];
                    }
                }
            }
        } finally {
            deleteTree(tmp);
        }
    }

    public static void main(String[] args) throws Exception {
        testProtocolUnitRoundTrip();
        testSegmentRollingCrcAndRecovery();
        testOffsetStoreAndConsumerGroups();
        testNioTcpBrokerPartitioningAndRestartRecovery();
        testMultiClientNioConcurrency();
        testMalformedFramesAndErrorHandling();
        testBoundaryAndLargePayloads();
        testBackpressureExcessMembersAndCorruptionGuards();
        System.out.println("java-kafka-broker: 8/8 unit and integration suites passed");
    }
}
