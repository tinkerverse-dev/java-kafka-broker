package dev.tinkerverse.kafka;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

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
        if (respLen <= 0 || respLen > Protocol.MAX_FRAME_BYTES) {
            throw new IOException("Invalid response frame length: " + respLen);
        }
        byte[] respBytes = new byte[respLen];
        in.readFully(respBytes);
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
        List<SegmentLog.LogRecord> outList = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            long off = dis.readLong();
            long ts = dis.readLong();
            byte[] k = Protocol.readBytes(dis);
            byte[] v = Protocol.readBytes(dis);
            outList.add(new SegmentLog.LogRecord(off, ts, k, v));
        }
        return outList;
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

    public ConsumerGroupCoordinator.JoinResult joinGroup(String group, String topic, String memberId) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(baos);
        dos.writeByte(Protocol.OP_JOIN_GROUP);
        Protocol.writeString(dos, group);
        Protocol.writeString(dos, topic);
        Protocol.writeString(dos, memberId);
        dos.flush();
        DataInputStream dis = sendRpc(baos.toByteArray());
        int gen = dis.readInt();
        String id = Protocol.readString(dis);
        int count = dis.readInt();
        List<Integer> parts = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            parts.add(dis.readInt());
        }
        return new ConsumerGroupCoordinator.JoinResult(gen, id, parts);
    }

    public int leaveGroup(String group, String memberId) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(baos);
        dos.writeByte(Protocol.OP_LEAVE_GROUP);
        Protocol.writeString(dos, group);
        Protocol.writeString(dos, memberId);
        dos.flush();
        return sendRpc(baos.toByteArray()).readInt();
    }

    public ConsumerGroupCoordinator.GroupDescription describeGroup(String group) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(baos);
        dos.writeByte(Protocol.OP_DESCRIBE_GROUP);
        Protocol.writeString(dos, group);
        dos.flush();
        DataInputStream dis = sendRpc(baos.toByteArray());
        String topic = Protocol.readString(dis);
        int gen = dis.readInt();
        int memberCount = dis.readInt();
        Map<String, List<Integer>> assignments = new LinkedHashMap<>();
        for (int i = 0; i < memberCount; i++) {
            String member = Protocol.readString(dis);
            int pCount = dis.readInt();
            List<Integer> plist = new ArrayList<>(pCount);
            for (int j = 0; j < pCount; j++) {
                plist.add(dis.readInt());
            }
            assignments.put(member, plist);
        }
        int progCount = dis.readInt();
        List<ConsumerGroupCoordinator.PartitionProgress> progress = new ArrayList<>(progCount);
        for (int i = 0; i < progCount; i++) {
            int p = dis.readInt();
            long committed = dis.readLong();
            long endOff = dis.readLong();
            long lag = dis.readLong();
            progress.add(new ConsumerGroupCoordinator.PartitionProgress(p, committed, endOff, lag));
        }
        return new ConsumerGroupCoordinator.GroupDescription(group, topic, gen, assignments, progress);
    }

    public Map<String, List<Long>> listTopics() throws IOException {
        byte[] req = new byte[]{Protocol.OP_LIST_TOPICS};
        DataInputStream dis = sendRpc(req);
        int count = dis.readInt();
        Map<String, List<Long>> res = new TreeMap<>();
        for (int i = 0; i < count; i++) {
            String name = Protocol.readString(dis);
            int pCount = dis.readInt();
            List<Long> ends = new ArrayList<>(pCount);
            for (int j = 0; j < pCount; j++) {
                ends.add(dis.readLong());
            }
            res.put(name, ends);
        }
        return res;
    }

    @Override
    public void close() throws IOException {
        socket.close();
    }
}
