package dev.tinkerverse.kafka;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.ArrayDeque;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Queue;

public final class KafkaBrokerServer implements Closeable {
    private static final class ConnState {
        final ByteBuffer lenBuf = ByteBuffer.allocate(4);
        ByteBuffer bodyBuf = null;
        final Queue<ByteBuffer> writeQueue = new ArrayDeque<>();
    }

    private final TopicManager topics;
    private final OffsetStore offsetStore;
    private final ConsumerGroupCoordinator coordinator;
    private final Selector selector;
    private final ServerSocketChannel serverChan;
    private final int port;
    private volatile boolean running = true;
    private final Thread loopThread;

    public KafkaBrokerServer(String host, int bindPort, TopicManager topics, OffsetStore offsetStore) throws IOException {
        this(host, bindPort, topics, offsetStore, new ConsumerGroupCoordinator());
    }

    public KafkaBrokerServer(
        String host,
        int bindPort,
        TopicManager topics,
        OffsetStore offsetStore,
        ConsumerGroupCoordinator coordinator
    ) throws IOException {
        this.topics = topics;
        this.offsetStore = offsetStore;
        this.coordinator = coordinator;
        this.selector = Selector.open();
        this.serverChan = ServerSocketChannel.open();
        this.serverChan.configureBlocking(false);
        this.serverChan.bind(new InetSocketAddress(host, bindPort));
        this.serverChan.register(selector, SelectionKey.OP_ACCEPT);
        this.port = ((InetSocketAddress) serverChan.getLocalAddress()).getPort();
        this.loopThread = new Thread(this::eventLoop, "kafka-nio-selector");
        this.loopThread.start();
    }

    public int port() {
        return port;
    }

    private void closeKey(SelectionKey key) {
        try {
            key.cancel();
            key.channel().close();
        } catch (IOException ignored) {
        }
    }

    private void eventLoop() {
        while (running) {
            try {
                selector.select(50);
                Iterator<SelectionKey> it = selector.selectedKeys().iterator();
                while (it.hasNext()) {
                    SelectionKey key = it.next();
                    it.remove();
                    if (!key.isValid()) continue;
                    try {
                        if (key.isAcceptable()) {
                            handleAccept();
                        } else {
                            if (key.isReadable()) handleRead(key);
                            if (key.isValid() && key.isWritable()) handleWrite(key);
                        }
                    } catch (IOException | RuntimeException clientErr) {
                        if (key.channel() != serverChan) {
                            closeKey(key);
                        }
                    }
                }
            } catch (IOException ignored) {
                if (!running) break;
            }
        }
    }

    private void handleAccept() throws IOException {
        SocketChannel client = serverChan.accept();
        if (client != null) {
            client.configureBlocking(false);
            client.register(selector, SelectionKey.OP_READ, new ConnState());
        }
    }

    private void handleRead(SelectionKey key) throws IOException {
        SocketChannel ch = (SocketChannel) key.channel();
        ConnState st = (ConnState) key.attachment();

        for (int frames = 0; frames < 16; frames++) {
            if (st.bodyBuf == null) {
                int n = ch.read(st.lenBuf);
                if (n < 0) {
                    closeKey(key);
                    return;
                }
                if (n == 0 || st.lenBuf.hasRemaining()) {
                    return;
                }
                st.lenBuf.flip();
                int frameLen = st.lenBuf.getInt();
                st.lenBuf.clear();
                if (frameLen <= 0 || frameLen > Protocol.MAX_FRAME_BYTES) {
                    closeKey(key);
                    return;
                }
                st.bodyBuf = ByteBuffer.allocate(frameLen);
            }

            int n = ch.read(st.bodyBuf);
            if (n < 0) {
                closeKey(key);
                return;
            }
            if (st.bodyBuf.hasRemaining()) {
                return;
            }

            byte[] req = st.bodyBuf.array();
            st.bodyBuf = null;
            byte[] resp = processRequest(req);
            st.writeQueue.add(Protocol.wrapFrame(resp));
            key.interestOps(key.interestOps() | SelectionKey.OP_WRITE);
        }
    }

    private void handleWrite(SelectionKey key) throws IOException {
        SocketChannel ch = (SocketChannel) key.channel();
        ConnState st = (ConnState) key.attachment();
        while (!st.writeQueue.isEmpty()) {
            ByteBuffer head = st.writeQueue.peek();
            ch.write(head);
            if (head.hasRemaining()) return;
            st.writeQueue.poll();
        }
        key.interestOps(key.interestOps() & ~SelectionKey.OP_WRITE);
    }

    private byte[] processRequest(byte[] reqBytes) {
        try {
            DataInputStream dis = new DataInputStream(new ByteArrayInputStream(reqBytes));
            byte op = dis.readByte();
            ByteArrayOutputStream bodyOut = new ByteArrayOutputStream();
            DataOutputStream dos = new DataOutputStream(bodyOut);

            switch (op) {
                case Protocol.OP_PRODUCE -> {
                    String topic = Protocol.readString(dis);
                    byte[] key = Protocol.readBytes(dis);
                    byte[] val = Protocol.readBytes(dis);
                    TopicManager.ProduceResult res = topics.produce(topic, key, val);
                    dos.writeInt(res.partition());
                    dos.writeLong(res.offset());
                    dos.flush();
                    return Protocol.buildOk(bodyOut.toByteArray());
                }
                case Protocol.OP_FETCH -> {
                    String topic = Protocol.readString(dis);
                    int partition = dis.readInt();
                    long offset = dis.readLong();
                    int maxRec = dis.readInt();
                    List<SegmentLog.LogRecord> recs = topics.fetch(topic, partition, offset, maxRec);
                    int fitCount = 0;
                    long approxBytes = 5L; // 1B status + 4B count
                    for (SegmentLog.LogRecord r : recs) {
                        long recWire = 24L + r.key().length + r.value().length;
                        if (fitCount > 0 && approxBytes + recWire > Protocol.MAX_FRAME_BYTES) {
                            break;
                        }
                        approxBytes += recWire;
                        fitCount++;
                    }
                    dos.writeInt(fitCount);
                    for (int i = 0; i < fitCount; i++) {
                        SegmentLog.LogRecord r = recs.get(i);
                        dos.writeLong(r.offset());
                        dos.writeLong(r.timestamp());
                        Protocol.writeBytes(dos, r.key());
                        Protocol.writeBytes(dos, r.value());
                    }
                    dos.flush();
                    return Protocol.buildOk(bodyOut.toByteArray());
                }
                case Protocol.OP_COMMIT_OFFSET -> {
                    String group = Protocol.readString(dis);
                    String topic = Protocol.readString(dis);
                    int partition = dis.readInt();
                    long offset = dis.readLong();
                    offsetStore.commit(group, topic, partition, offset);
                    return Protocol.buildOk(null);
                }
                case Protocol.OP_FETCH_OFFSET -> {
                    String group = Protocol.readString(dis);
                    String topic = Protocol.readString(dis);
                    int partition = dis.readInt();
                    long off = offsetStore.fetch(group, topic, partition);
                    dos.writeLong(off);
                    dos.flush();
                    return Protocol.buildOk(bodyOut.toByteArray());
                }
                case Protocol.OP_METADATA -> {
                    String topic = Protocol.readString(dis);
                    int numParts = dis.readInt();
                    int actual = topics.ensureTopic(topic, numParts);
                    dos.writeInt(actual);
                    dos.flush();
                    return Protocol.buildOk(bodyOut.toByteArray());
                }
                case Protocol.OP_JOIN_GROUP -> {
                    String group = Protocol.readString(dis);
                    String topic = Protocol.readString(dis);
                    String memberId = Protocol.readString(dis);
                    int partCount = topics.partitionCount(topic);
                    ConsumerGroupCoordinator.JoinResult joined = coordinator.join(group, topic, memberId, partCount);
                    dos.writeInt(joined.generationId());
                    Protocol.writeString(dos, joined.memberId());
                    dos.writeInt(joined.assignedPartitions().size());
                    for (int p : joined.assignedPartitions()) {
                        dos.writeInt(p);
                    }
                    dos.flush();
                    return Protocol.buildOk(bodyOut.toByteArray());
                }
                case Protocol.OP_LEAVE_GROUP -> {
                    String group = Protocol.readString(dis);
                    String memberId = Protocol.readString(dis);
                    String topic = coordinator.topicForGroup(group);
                    int partCount = (topic == null) ? 0 : topics.partitionCount(topic);
                    int gen = coordinator.leave(group, memberId, partCount);
                    dos.writeInt(gen);
                    dos.flush();
                    return Protocol.buildOk(bodyOut.toByteArray());
                }
                case Protocol.OP_DESCRIBE_GROUP -> {
                    String group = Protocol.readString(dis);
                    ConsumerGroupCoordinator.GroupDescription desc = coordinator.describe(group, topics, offsetStore);
                    Protocol.writeString(dos, desc.topic());
                    dos.writeInt(desc.generationId());
                    dos.writeInt(desc.assignments().size());
                    for (var entry : desc.assignments().entrySet()) {
                        Protocol.writeString(dos, entry.getKey());
                        dos.writeInt(entry.getValue().size());
                        for (int p : entry.getValue()) {
                            dos.writeInt(p);
                        }
                    }
                    dos.writeInt(desc.progress().size());
                    for (var prog : desc.progress()) {
                        dos.writeInt(prog.partition());
                        dos.writeLong(prog.committedOffset());
                        dos.writeLong(prog.endOffset());
                        dos.writeLong(prog.lag());
                    }
                    dos.flush();
                    return Protocol.buildOk(bodyOut.toByteArray());
                }
                case Protocol.OP_LIST_TOPICS -> {
                    Map<String, List<Long>> map = topics.listTopics();
                    dos.writeInt(map.size());
                    for (var entry : map.entrySet()) {
                        Protocol.writeString(dos, entry.getKey());
                        dos.writeInt(entry.getValue().size());
                        for (long endOff : entry.getValue()) {
                            dos.writeLong(endOff);
                        }
                    }
                    dos.flush();
                    return Protocol.buildOk(bodyOut.toByteArray());
                }
                default -> {
                    return Protocol.buildError("Unsupported opcode: " + op);
                }
            }
        } catch (IOException | IllegalArgumentException e) {
            try {
                return Protocol.buildError(e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName());
            } catch (IOException ignored) {
                return new byte[]{1};
            }
        }
    }

    @Override
    public void close() throws IOException {
        running = false;
        selector.wakeup();
        try {
            loopThread.join(3000);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
        for (SelectionKey k : selector.keys()) {
            try {
                k.channel().close();
            } catch (IOException ignored) {
            }
        }
        selector.close();
        serverChan.close();
    }
}
