package dev.tinkerverse.kafka;

import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.zip.CRC32;

public final class SegmentLog implements Closeable {
    public record LogRecord(long offset, long timestamp, byte[] key, byte[] value) {}

    public static final class CorruptLogException extends IOException {
        private static final long serialVersionUID = 1L;
        public CorruptLogException(String msg) {
            super(msg);
        }
    }

    private static final class Segment implements Closeable {
        final long baseOffset;
        final Path logPath;
        final Path indexPath;
        final FileChannel logChan;
        final FileChannel idxChan;
        long bytesWritten;
        long nextOffset;

        Segment(Path dir, long baseOffset) throws IOException {
            this.baseOffset = baseOffset;
            String stem = String.format("%020d", baseOffset);
            this.logPath = dir.resolve(stem + ".log");
            this.indexPath = dir.resolve(stem + ".index");
            this.logChan = FileChannel.open(
                logPath, StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE
            );
            this.idxChan = FileChannel.open(
                indexPath, StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE
            );
            this.bytesWritten = logChan.size();
            this.nextOffset = baseOffset;
        }

        @Override
        public void close() throws IOException {
            logChan.close();
            idxChan.close();
        }
    }

    private final Path dir;
    private final long maxSegmentBytes;
    private final List<Segment> segments = new ArrayList<>();
    private long nextOffset = 0L;

    public SegmentLog(Path dir, long maxSegmentBytes) throws IOException {
        this.dir = dir;
        this.maxSegmentBytes = Math.max(64L, maxSegmentBytes);
        Files.createDirectories(dir);
        recover();
    }

    private void recover() throws IOException {
        List<Long> baseOffsets = new ArrayList<>();
        try (var stream = Files.list(dir)) {
            stream.filter(p -> p.getFileName().toString().endsWith(".log")).forEach(p -> {
                String name = p.getFileName().toString();
                String stem = name.substring(0, name.length() - 4);
                baseOffsets.add(Long.parseLong(stem));
            });
        }
        baseOffsets.sort(Comparator.naturalOrder());

        if (baseOffsets.isEmpty()) {
            segments.add(new Segment(dir, 0L));
            nextOffset = 0L;
            return;
        }

        long expectedNext = baseOffsets.get(0);
        for (long base : baseOffsets) {
            Segment seg = new Segment(dir, base);
            long count = validateSegmentRecords(seg);
            seg.nextOffset = base + count;
            expectedNext = seg.nextOffset;
            segments.add(seg);
        }
        nextOffset = expectedNext;
    }

    private static int computeCrc(long offset, long ts, byte[] key, byte[] val) {
        CRC32 crc = new CRC32();
        ByteBuffer hdr = ByteBuffer.allocate(24);
        hdr.putLong(offset);
        hdr.putLong(ts);
        hdr.putInt(key.length);
        hdr.putInt(val.length);
        crc.update(hdr.array());
        crc.update(key);
        crc.update(val);
        return (int) crc.getValue();
    }

    private static long validateSegmentRecords(Segment seg) throws IOException {
        long size = seg.logChan.size();
        long pos = 0L;
        long count = 0L;
        ByteBuffer header = ByteBuffer.allocate(24);

        while (pos < size) {
            if (size - pos < 28L) {
                throw new CorruptLogException("Truncated record header at position " + pos);
            }
            header.clear();
            readFully(seg.logChan, header, pos);
            header.flip();
            long off = header.getLong();
            long ts = header.getLong();
            int klen = header.getInt();
            int vlen = header.getInt();
            if (off != seg.baseOffset + count) {
                throw new CorruptLogException("Unexpected record offset " + off + " (expected " + (seg.baseOffset + count) + ")");
            }
            if (klen < 0 || vlen < 0 || klen > Protocol.MAX_FIELD_BYTES || vlen > Protocol.MAX_FIELD_BYTES
                    || pos + 28L + (long) klen + (long) vlen > size) {
                throw new CorruptLogException("Invalid record lengths at offset " + off);
            }

            ByteBuffer body = ByteBuffer.allocate(klen + vlen + 4);
            readFully(seg.logChan, body, pos + 24L);
            body.flip();
            byte[] key = new byte[klen];
            byte[] val = new byte[vlen];
            body.get(key);
            body.get(val);
            int storedCrc = body.getInt();
            int actualCrc = computeCrc(off, ts, key, val);
            if (storedCrc != actualCrc) {
                throw new CorruptLogException("CRC32 mismatch at offset " + off);
            }

            pos += 28L + klen + vlen;
            count++;
        }
        return count;
    }

    private static void readFully(FileChannel chan, ByteBuffer buf, long position) throws IOException {
        long cursor = position;
        while (buf.hasRemaining()) {
            int n = chan.read(buf, cursor);
            if (n < 0) {
                throw new CorruptLogException("Unexpected EOF while reading segment");
            }
            cursor += n;
        }
    }

    public synchronized long append(byte[] key, byte[] value) throws IOException {
        byte[] safeKey = (key == null) ? new byte[0] : key;
        byte[] safeVal = (value == null) ? new byte[0] : value;
        if (safeKey.length > Protocol.MAX_FIELD_BYTES || safeVal.length > Protocol.MAX_FIELD_BYTES) {
            throw new IllegalArgumentException("Record key or value exceeds max field bytes");
        }

        Segment active = segments.get(segments.size() - 1);
        long recordSize = 28L + safeKey.length + safeVal.length;
        if (active.bytesWritten > 0L && active.bytesWritten + recordSize > maxSegmentBytes) {
            active.logChan.force(true);
            active.idxChan.force(true);
            active = new Segment(dir, nextOffset);
            segments.add(active);
        }

        long offset = nextOffset;
        long ts = System.currentTimeMillis();
        int crc = computeCrc(offset, ts, safeKey, safeVal);

        ByteArrayOutputStream baos = new ByteArrayOutputStream((int) recordSize);
        DataOutputStream dos = new DataOutputStream(baos);
        dos.writeLong(offset);
        dos.writeLong(ts);
        dos.writeInt(safeKey.length);
        dos.writeInt(safeVal.length);
        dos.write(safeKey);
        dos.write(safeVal);
        dos.writeInt(crc);
        dos.flush();

        long recPos = active.bytesWritten;
        ByteBuffer buf = ByteBuffer.wrap(baos.toByteArray());
        while (buf.hasRemaining()) {
            active.logChan.write(buf, recPos + buf.position());
        }
        ByteBuffer idxBuf = ByteBuffer.allocate(8);
        idxBuf.putInt((int) (offset - active.baseOffset));
        idxBuf.putInt((int) recPos);
        idxBuf.flip();
        long idxPos = active.idxChan.size();
        while (idxBuf.hasRemaining()) {
            active.idxChan.write(idxBuf, idxPos + idxBuf.position());
        }
        nextOffset = offset + 1L;
        active.bytesWritten += recordSize;
        active.nextOffset = nextOffset;
        return offset;
    }

    public synchronized List<LogRecord> readFrom(long startOffset, int maxRecords) throws IOException {
        List<LogRecord> result = new ArrayList<>();
        if (startOffset < 0L || maxRecords <= 0) {
            return result;
        }
        for (Segment seg : segments) {
            if (seg.nextOffset <= startOffset) {
                continue;
            }
            long pos = lookupPosition(seg, startOffset);
            long size = seg.logChan.size();
            ByteBuffer header = ByteBuffer.allocate(24);
            while (pos < size && result.size() < maxRecords) {
                if (size - pos < 28L) {
                    throw new CorruptLogException("Truncated record header at position " + pos);
                }
                header.clear();
                readFully(seg.logChan, header, pos);
                header.flip();
                long off = header.getLong();
                long ts = header.getLong();
                int klen = header.getInt();
                int vlen = header.getInt();
                if (klen < 0 || vlen < 0 || klen > Protocol.MAX_FIELD_BYTES || vlen > Protocol.MAX_FIELD_BYTES
                        || pos + 28L + (long) klen + (long) vlen > size) {
                    throw new CorruptLogException("Invalid record lengths while reading offset " + off);
                }
                ByteBuffer body = ByteBuffer.allocate(klen + vlen + 4);
                readFully(seg.logChan, body, pos + 24L);
                body.flip();
                byte[] key = new byte[klen];
                byte[] val = new byte[vlen];
                body.get(key);
                body.get(val);
                int crc = body.getInt();
                if (crc != computeCrc(off, ts, key, val)) {
                    throw new CorruptLogException("CRC32 failure reading offset " + off);
                }
                if (off >= startOffset) {
                    result.add(new LogRecord(off, ts, key, val));
                }
                pos += 28L + klen + vlen;
            }
            if (result.size() >= maxRecords) {
                break;
            }
        }
        return result;
    }

    private static long lookupPosition(Segment seg, long targetOffset) throws IOException {
        long idxSize = seg.idxChan.size();
        int entries = (int) (idxSize / 8L);
        int relTarget = (int) Math.max(0L, targetOffset - seg.baseOffset);
        if (entries == 0 || relTarget == 0) {
            return 0L;
        }
        int lo = 0;
        int hi = entries - 1;
        long bestPos = 0L;
        ByteBuffer slot = ByteBuffer.allocate(8);
        while (lo <= hi) {
            int mid = (lo + hi) >>> 1;
            slot.clear();
            readFully(seg.idxChan, slot, mid * 8L);
            slot.flip();
            int relOff = slot.getInt();
            int filePos = slot.getInt();
            if (relOff <= relTarget) {
                bestPos = filePos;
                lo = mid + 1;
            } else {
                hi = mid - 1;
            }
        }
        return bestPos;
    }

    public synchronized int segmentCount() {
        return segments.size();
    }

    public synchronized long endOffset() {
        return nextOffset;
    }

    @Override
    public synchronized void close() throws IOException {
        for (Segment seg : segments) {
            seg.close();
        }
        segments.clear();
    }
}
