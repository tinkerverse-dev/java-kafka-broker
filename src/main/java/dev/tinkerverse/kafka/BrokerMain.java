package dev.tinkerverse.kafka;

import java.nio.file.Path;

public final class BrokerMain {
    private BrokerMain() {}

    public static void main(String[] args) throws Exception {
        int port = 9092;
        Path dir = Path.of("kafka-data");
        long maxSeg = 1024L * 1024L;
        for (int i = 0; i + 1 < args.length; i++) {
            switch (args[i]) {
                case "--port" -> port = Integer.parseInt(args[++i]);
                case "--dir" -> dir = Path.of(args[++i]);
                case "--segment-bytes" -> maxSeg = Long.parseLong(args[++i]);
                default -> {}
            }
        }
        try (TopicManager topics = new TopicManager(dir, maxSeg);
             KafkaBrokerServer server = new KafkaBrokerServer("127.0.0.1", port, topics, new OffsetStore(dir))) {
            System.out.println("Kafka broker listening on port " + server.port());
            Thread.sleep(Long.MAX_VALUE);
        }
    }
}
