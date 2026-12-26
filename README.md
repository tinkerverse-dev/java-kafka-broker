# java-kafka-broker

[![CI](https://github.com/tinkerverse-dev/java-kafka-broker/actions/workflows/ci.yml/badge.svg)](https://github.com/tinkerverse-dev/java-kafka-broker/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

A durable Kafka-style distributed commit-log broker implemented in pure Java 21 LTS using only the JDK standard library (`java.nio.channels`, `java.util.zip.CRC32`). Records are appended to CRC32-verified segmented `.log` and `.index` files, routed across topic partitions by FNV-1a key hash or round-robin, coordinated across consumer groups with generation-based rebalancing and lag tracking, and served over a non-blocking `Selector` TCP event loop.

## Architecture

```
+-----------------------+     +-----------------------+
| Producer / Admin      |     | Consumer Group        |
| KafkaClient (TCP)     |     | Members (TCP)         |
+-----------+-----------+     +-----------+-----------+
            |  Length-prefixed binary RPC |
            +--------------+--------------+
                           v
+-------------------------------------------------------------------+
| KafkaBrokerServer (single-threaded java.nio.channels.Selector)    |
|  - Non-blocking OP_ACCEPT / OP_READ / OP_WRITE per ConnState      |
|  - Per-connection error isolation & frame size bounds (16 MiB)    |
+-------+-------------------------+-------------------------+-------+
        |                         |                         |
        v                         v                         v
+---------------+       +-------------------+       +---------------+
| TopicManager  |       | ConsumerGroup     |       | OffsetStore   |
| - FNV-1a hash |       | Coordinator       |       | - Atomic tmp  |
| - Round-robin |       | - Join / Leave    |       |   + move      |
| - Validation  |       | - Generation IDs  |       | - Uncommitted |
+-------+-------+       | - Lag reporting   |       |   sentinel -1 |
        |               +-------------------+       +---------------+
        v
+-------------------------------------------------------------------+
| SegmentLog (<dataDir>/<topic>/partition-N/)                       |
|  - 00000000000000000000.log   (append-only records + CRC32)       |
|  - 00000000000000000000.index (8-byte relOffset->pos binary srch) |
|  - Automatic segment rolling and startup CRC32 integrity check    |
+-------------------------------------------------------------------+
```

## On-Disk Segment Record Layout

Each record in `%020d.log` is written sequentially in big-endian byte order:

```
+---------------+---------------+---------+---------+--------+----------+---------+
| offset (8B)   | timestamp(8B) | klen(4B)| vlen(4B)| key    | value    | crc32(4B)|
+---------------+---------------+---------+---------+--------+----------+---------+
```

The companion `%020d.index` stores fixed 8-byte entries `(relative_offset: int32, file_position: int32)`, queried with binary search on `readFrom()` before scanning forward in the segment.

## Wire Protocol

Every request and response is framed as `[uint32 length][payload bytes]`. Response payloads begin with status `0` (OK) followed by opcode-specific fields, or status `1` followed by a UTF-8 error message.

| Opcode | Name | Request Fields | Response Body |
| --- | --- | --- | --- |
| `1` | `OP_PRODUCE` | `topic`, `key[]`, `value[]` | `partition`, `offset` |
| `2` | `OP_FETCH` | `topic`, `partition`, `offset`, `maxRecords` | `count`, records `(offset, ts, key, value)` |
| `3` | `OP_COMMIT_OFFSET` | `group`, `topic`, `partition`, `offset` | empty |
| `4` | `OP_FETCH_OFFSET` | `group`, `topic`, `partition` | `offset` (`-1` if uncommitted) |
| `5` | `OP_METADATA` | `topic`, `numPartitions` | `actualPartitions` |
| `6` | `OP_JOIN_GROUP` | `group`, `topic`, `memberId` | `generationId`, `memberId`, `assignedPartitions[]` |
| `7` | `OP_LEAVE_GROUP` | `group`, `memberId` | `generationId` |
| `8` | `OP_DESCRIBE_GROUP` | `group` | `topic`, `generationId`, assignments, partition lag |
| `9` | `OP_LIST_TOPICS` | none | topic names and per-partition end offsets |

## Requirements

- OpenJDK 21 LTS (`javac`, `java`)

## Build and Test

```sh
make clean all
make test
make clean
```

To run the broker standalone:

```sh
make all
java -cp build/classes dev.tinkerverse.kafka.BrokerMain --port 9092 --dir kafka-data --segment-bytes 1048576
```

### Verification Suites

`TestRunner` runs 8 deterministic suites under `javac -Xlint:all -Werror` and `java -ea`:

1. **Protocol unit round-trip**: UTF-8 strings, null/empty arrays, negative length rejection, and truncated `EOFException` handling.
2. **Segment rolling, CRC32, and recovery**: multi-segment rollover, index lookups, restart recovery, and single-bit corruption rejection.
3. **Offset store and consumer groups**: `-1` uncommitted sentinel, `JOIN_GROUP` 1->2->3 round-robin rebalancing across 6 partitions, `LEAVE_GROUP` rebalancing, and `DESCRIBE_GROUP` lag calculation.
4. **NIO TCP partitioning and restart recovery**: FNV-1a key determinism, `LIST_TOPICS` high watermarks, and full log + offset recovery across broker restarts.
5. **Multi-client NIO concurrency**: 8 concurrent client threads (4 producers writing 400 messages + 4 consumers fetching and committing offsets) over a single `Selector` loop.
6. **Malformed frames and error handling**: unknown opcodes, truncated bodies, negative field lengths, invalid/oversized outer frame lengths, 1-byte fragmented slow TCP writes, and domain error checks.
7. **Boundary payloads**: zero-byte records and payloads larger than `maxSegmentBytes`.
8. **Backpressure, excess members, and corruption guards**: reserved topic rejection (`.`, `..`, `__*`), whitespace-safe offset reload, runtime `CorruptLogException` on negative record lengths, `members > partitions` rebalancing, and multi-megabyte `OP_WRITE` backpressure over a slow-reading TCP socket.

```text
java -ea -cp build/classes:build/test-classes dev.tinkerverse.kafka.TestRunner
java-kafka-broker: 8/8 unit and integration suites passed
```

## Design Trade-offs

- **Single-threaded NIO `Selector` vs. thread-per-connection**: One event loop handles concurrent clients with bounded memory and deterministic framing state, though disk `FileChannel` writes happen inline on the selector thread rather than a separate I/O pool.
- **Atomic file rewrite for offsets vs. internal compacted topic**: Persisting `__consumer_offsets.dat` via temp-file + atomic rename keeps recovery trivial without needing log compaction, at the cost of O(N) write amplification as the number of tracked groups grows.
- **In-memory consumer group state**: Group membership and round-robin assignments live in `ConsumerGroupCoordinator` while committed offsets persist on disk. Rejoining after a broker restart rebuilds assignments cleanly from persisted offsets.
- **Single-broker scope**: This implementation focuses on local durability, framing, partitioning, and group coordination rather than multi-broker ISR replication or Raft/KRaft leader election.

## License

MIT
