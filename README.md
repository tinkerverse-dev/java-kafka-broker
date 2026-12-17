# java-kafka-broker

A durable Kafka-style distributed log broker implemented in pure Java 21 LTS using only the JDK standard library (`java.nio.channels`, `java.util.zip.CRC32`). It stores records in CRC32-verified segmented append-only `.log` and `.index` files, partitions topics using key-hash and round-robin assignment, persists consumer-group offsets atomically, and serves framed binary RPC commands over a non-blocking `Selector` TCP event loop.

## Components

- `SegmentLog`: Segmented `%020d.log` + `%020d.index` disk storage with CRC32 checksum verification, automatic segment rolling, and restart recovery
- `TopicManager`: Multi-topic / multi-partition storage manager with deterministic FNV key hashing and round-robin partitioning
- `OffsetStore`: Atomic durable consumer-group offset store
- `Protocol`, `KafkaBrokerServer`, `KafkaClient`: Length-prefixed binary TCP protocol over non-blocking `java.nio.channels.Selector`
- `TestRunner`: Zero-dependency integration suite testing segment rolling, CRC32 corruption detection, NIO TCP networking, and disk recovery across broker restarts

## Build and Test

```sh
make all
make test
make clean
```

## License

MIT
