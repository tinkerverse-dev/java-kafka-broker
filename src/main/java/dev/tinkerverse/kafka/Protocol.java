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
        int len = dis.readInt();
        byte[] b = dis.readNBytes(len);
        return new String(b, StandardCharsets.UTF_8);
    }

    public static byte[] readBytes(DataInputStream dis) throws IOException {
        int len = dis.readInt();
        return dis.readNBytes(len);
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
        writeString(dos, msg);
        dos.flush();
        return baos.toByteArray();
    }
}
