package dev.tinkerverse.kafka;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

public final class Protocol {
    public static final byte OP_PRODUCE = 1;
    public static final byte OP_FETCH = 2;
    public static final byte OP_COMMIT_OFFSET = 3;
    public static final byte OP_FETCH_OFFSET = 4;
    public static final byte OP_METADATA = 5;
    public static final byte OP_JOIN_GROUP = 6;
    public static final byte OP_LEAVE_GROUP = 7;
    public static final byte OP_DESCRIBE_GROUP = 8;
    public static final byte OP_LIST_TOPICS = 9;

    public static final int MAX_FRAME_BYTES = 16 * 1024 * 1024;
    public static final int MAX_FIELD_BYTES = 4 * 1024 * 1024;

    private Protocol() {}

    public static void writeString(DataOutputStream dos, String s) throws IOException {
        byte[] b = (s == null) ? new byte[0] : s.getBytes(StandardCharsets.UTF_8);
        dos.writeInt(b.length);
        dos.write(b);
    }

    public static void writeBytes(DataOutputStream dos, byte[] b) throws IOException {
        byte[] safe = (b == null) ? new byte[0] : b;
        dos.writeInt(safe.length);
        dos.write(safe);
    }

    public static String readString(DataInputStream dis) throws IOException {
        byte[] b = readBytes(dis);
        return new String(b, StandardCharsets.UTF_8);
    }

    public static byte[] readBytes(DataInputStream dis) throws IOException {
        int len = dis.readInt();
        if (len < 0 || len > MAX_FIELD_BYTES) {
            throw new IOException("Invalid field length: " + len);
        }
        byte[] b = new byte[len];
        dis.readFully(b);
        return b;
    }

    public static ByteBuffer wrapFrame(byte[] payload) {
        ByteBuffer buf = ByteBuffer.allocate(4 + payload.length);
        buf.putInt(payload.length);
        buf.put(payload);
        buf.flip();
        return buf;
    }

    public static byte[] buildOk(byte[] body) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(baos);
        dos.writeByte(0);
        if (body != null) {
            dos.write(body);
        }
        dos.flush();
        return baos.toByteArray();
    }

    public static byte[] buildError(String msg) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(baos);
        dos.writeByte(1);
        writeString(dos, msg == null ? "internal error" : msg);
        dos.flush();
        return baos.toByteArray();
    }
}
