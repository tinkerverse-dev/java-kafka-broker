package dev.tinkerverse.kafka;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;

public final class KafkaClient implements Closeable {
    private final Socket socket;
    private final DataInputStream in;
    private final DataOutputStream out;

    public KafkaClient(String host, int port) throws IOException {
        this.socket = new Socket(host, port);
        this.socket.setSoTimeout(5000);
        this.in = new DataInputStream(socket.getInputStream());
        this.out = new DataOutputStream(socket.getOutputStream());
    }

    private DataInputStream sendRpc(byte[] reqPayload) throws IOException {
        out.writeInt(reqPayload.length);
        out.write(reqPayload);
        out.flush();

        int respLen = in.readInt();
        byte[] respBytes = in.readNBytes(respLen);
        DataInputStream dis = new DataInputStream(new ByteArrayInputStream(respBytes));
        byte status = dis.readByte();
        if (status != 0) {
            throw new IOException("Broker error: " + Protocol.readString(dis));
        }
        return dis;
    }

    public int ensureTopic(String topic, int partitions) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(baos);
        dos.writeByte(Protocol.OP_METADATA);
        Protocol.writeString(dos, topic);
        dos.writeInt(partitions);
        dos.flush();
        return sendRpc(baos.toByteArray()).readInt();
    }

    public TopicManager.ProduceResult produce(String topic, byte[] key, byte[] value) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(baos);
        dos.writeByte(Protocol.OP_PRODUCE);
        Protocol.writeString(dos, topic);
        Protocol.writeBytes(dos, key);
        Protocol.writeBytes(dos, value);
        dos.flush();
        DataInputStream dis = sendRpc(baos.toByteArray());
        return new TopicManager.ProduceResult(dis.readInt(), dis.readLong());
    }

    public List<SegmentLog.LogRecord> fetch(String topic, int partition, long offset, int maxRecords) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(baos);
        dos.writeByte(Protocol.OP_FETCH);
        Protocol.writeString(dos, topic);
        dos.writeInt(partition);
        dos.writeLong(offset);
        dos.writeInt(maxRecords);
        dos.flush();
        DataInputStream dis = sendRpc(baos.toByteArray());
        int count = dis.readInt();
        List<SegmentLog.LogRecord> out = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            long off = dis.readLong();
            long ts = dis.readLong();
            byte[] k = Protocol.readBytes(dis);
            byte[] v = Protocol.readBytes(dis);
            out.add(new SegmentLog.LogRecord(off, ts, k, v));
        }
        return out;
    }

    public void commitOffset(String group, String topic, int partition, long offset) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(baos);
        dos.writeByte(Protocol.OP_COMMIT_OFFSET);
        Protocol.writeString(dos, group);
        Protocol.writeString(dos, topic);
        dos.writeInt(partition);
        dos.writeLong(offset);
        dos.flush();
        sendRpc(baos.toByteArray());
    }

    public long fetchOffset(String group, String topic, int partition) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(baos);
        dos.writeByte(Protocol.OP_FETCH_OFFSET);
        Protocol.writeString(dos, group);
        Protocol.writeString(dos, topic);
        dos.writeInt(partition);
        dos.flush();
        return sendRpc(baos.toByteArray()).readLong();
    }

    @Override
    public void close() throws IOException {
        socket.close();
    }
}
