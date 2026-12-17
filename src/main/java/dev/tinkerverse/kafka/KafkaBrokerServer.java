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
import java.util.Queue;

public final class KafkaBrokerServer implements Closeable {
    private static final class ConnState {
        ByteBuffer lenBuf = ByteBuffer.allocate(4);
        ByteBuffer bodyBuf = null;
        final Queue<ByteBuffer> writeQueue = new ArrayDeque<>();
    }

    private final TopicManager topics;
    private final OffsetStore offsetStore;
    private final Selector selector;
    private final ServerSocketChannel serverChan;
    private final int port;
    private volatile boolean running = true;
    private final Thread loopThread;

    public KafkaBrokerServer(String host, int bindPort, TopicManager topics, OffsetStore offsetStore) throws IOException {
        this.topics = topics;
        this.offsetStore = offsetStore;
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

    private void eventLoop() {
        while (running) {
            try {
                selector.select(50);
                Iterator<SelectionKey> it = selector.selectedKeys().iterator();
                while (it.hasNext()) {
                    SelectionKey key = it.next();
                    it.remove();
                    if (!key.isValid()) continue;
                    if (key.isAcceptable()) {
                        handleAccept();
                    } else {
                        if (key.isReadable()) handleRead(key);
                        if (key.isValid() && key.isWritable()) handleWrite(key);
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

        if (st.bodyBuf == null) {
            int n = ch.read(st.lenBuf);
            if (n < 0) {
                ch.close();
                return;
            }
            if (st.lenBuf.hasRemaining()) return;
            st.lenBuf.flip();
            int frameLen = st.lenBuf.getInt();
            st.lenBuf.clear();
            if (frameLen <= 0 || frameLen > 16 * 1024 * 1024) {
                ch.close();
                return;
            }
            st.bodyBuf = ByteBuffer.allocate(frameLen);
        }

        int n = ch.read(st.bodyBuf);
        if (n < 0) {
            ch.close();
            return;
        }
        if (st.bodyBuf.hasRemaining()) return;

        byte[] req = st.bodyBuf.array();
        st.bodyBuf = null;
        byte[] resp = processRequest(req);
        st.writeQueue.add(Protocol.wrapFrame(resp));
        key.interestOps(key.interestOps() | SelectionKey.OP_WRITE);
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
                    dos.writeInt(recs.size());
                    for (SegmentLog.LogRecord r : recs) {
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
                default -> {
                    return Protocol.buildError("Unsupported opcode: " + op);
                }
            }
        } catch (IOException e) {
            try {
                return Protocol.buildError(e.getMessage());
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
            k.channel().close();
        }
        selector.close();
        serverChan.close();
    }
}
