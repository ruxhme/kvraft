package kvraft.bench;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.Vector;
import java.util.concurrent.TimeUnit;
import site.ycsb.ByteArrayByteIterator;
import site.ycsb.ByteIterator;
import site.ycsb.DB;
import site.ycsb.DBException;
import site.ycsb.Status;

/** One connection per YCSB worker. Each record is a single Raft value. */
public final class KvraftDB extends DB {
    private static final int MAX_FRAME_BYTES = 64 * 1024 * 1024;
    // Leave time for the next request to reach the server before its 3-second idle timeout.
    private static final long IDLE_RECONNECT_NANOS = TimeUnit.MILLISECONDS.toNanos(2500);
    private static final String FIELD = "field0";
    private static final byte[] NAMESPACE = "ycsb/".getBytes(StandardCharsets.US_ASCII);

    private String host;
    private int port;
    private Socket socket;
    private DataInputStream input;
    private DataOutputStream output;
    private long lastActivityNanos;

    @Override
    public void init() throws DBException {
        if (!"1".equals(getProperties().getProperty("fieldcount"))) {
            throw new DBException("kvraft requires fieldcount=1");
        }
        host = getProperties().getProperty("kvraft.host", "127.0.0.1");
        try {
            port = Integer.parseInt(getProperties().getProperty("kvraft.port", "7101"));
            lastActivityNanos = System.nanoTime();
            connect();
        } catch (IOException | IllegalArgumentException error) {
            throw new DBException(error);
        }
    }

    private void connect() throws IOException {
        Socket connection = new Socket();
        try {
            connection.setTcpNoDelay(true);
            connection.setSoTimeout(3000);
            connection.connect(new InetSocketAddress(host, port), 2000);
            input = new DataInputStream(new BufferedInputStream(connection.getInputStream()));
            output = new DataOutputStream(new BufferedOutputStream(connection.getOutputStream()));
            socket = connection;
        } catch (IOException | RuntimeException error) {
            connection.close();
            throw error;
        }
    }

    @Override
    public void cleanup() {
        closeConnection();
    }

    private void closeConnection() {
        if (socket != null) {
            try {
                socket.close();
            } catch (IOException ignored) {
                // The socket is discarded even if close reports an error.
            }
            socket = null;
        }
    }

    @Override
    public Status read(String table, String key, Set<String> fields, Map<String, ByteIterator> result) {
        if (fields != null && fields.stream().anyMatch(field -> !FIELD.equals(field))) {
            return Status.BAD_REQUEST;
        }
        return request(3, table, key, null, fields == null || fields.contains(FIELD) ? result : null);
    }

    @Override
    public Status insert(String table, String key, Map<String, ByteIterator> values) {
        if (values.size() != 1 || !values.containsKey(FIELD)) {
            return Status.BAD_REQUEST;
        }
        return request(2, table, key, values.get(FIELD).toArray(), null);
    }

    @Override
    public Status update(String table, String key, Map<String, ByteIterator> values) {
        return insert(table, key, values);
    }

    @Override
    public Status delete(String table, String key) {
        return request(4, table, key, null, null);
    }

    @Override
    public Status scan(String table, String startKey, int count, Set<String> fields,
                       Vector<HashMap<String, ByteIterator>> result) {
        if (count < 0 || count > 1000 || (fields != null && fields.stream().anyMatch(f -> !FIELD.equals(f)))) {
            return Status.BAD_REQUEST;
        }
        byte[] prefix = tablePrefix(table);
        byte[] start = wireKey(prefix, startKey);
        byte[] end = prefix.clone();
        int last = end.length - 1;
        while ((end[last] & 255) == 255) {
            last--;
        }
        end[last]++;
        end = Arrays.copyOf(end, last + 1);
        try {
            ByteArrayOutputStream message = new ByteArrayOutputStream();
            DataOutputStream frame = new DataOutputStream(message);
            frame.writeByte(5);
            writeBytes(frame, start);
            frame.writeByte(1);
            writeBytes(frame, end);
            frame.writeInt(count);
            if (message.size() > MAX_FRAME_BYTES) {
                return Status.BAD_REQUEST;
            }
            DataInputStream reply = exchange(message);
            int tag = reply.readUnsignedByte();
            if (tag == 0x83) {
                readFinalField(reply);
                return Status.ERROR;
            }
            if (tag != 0x84) {
                throw new IOException("unexpected scan response");
            }
            int rows = reply.readInt();
            if (rows < 0 || rows > count) {
                throw new IOException("invalid scan row count");
            }
            byte[] previous = null;
            ArrayList<HashMap<String, ByteIterator>> decoded = new ArrayList<>(rows);
            for (int i = 0; i < rows; i++) {
                byte[] key = readBytes(reply);
                byte[] value = readBytes(reply);
                if (Arrays.compareUnsigned(key, start) < 0 || Arrays.compareUnsigned(key, end) >= 0
                        || (previous != null && Arrays.compareUnsigned(previous, key) >= 0)) {
                    return Status.UNEXPECTED_STATE;
                }
                previous = key;
                HashMap<String, ByteIterator> row = new HashMap<>();
                if (fields == null || fields.contains(FIELD)) {
                    row.put(FIELD, new ByteArrayByteIterator(value));
                }
                decoded.add(row);
            }
            if (reply.available() != 0) {
                throw new IOException("trailing bytes in scan response");
            }
            result.addAll(decoded);
            return Status.OK;
        } catch (IOException error) {
            closeConnection();
            return Status.SERVICE_UNAVAILABLE;
        }
    }

    private Status request(int tag, String table, String key, byte[] value, Map<String, ByteIterator> result) {
        try {
            ByteArrayOutputStream message = new ByteArrayOutputStream();
            DataOutputStream frame = new DataOutputStream(message);
            frame.writeByte(tag);
            writeBytes(frame, wireKey(tablePrefix(table), key));
            if (value != null) {
                writeBytes(frame, value);
            }
            if (message.size() > MAX_FRAME_BYTES) {
                return Status.BAD_REQUEST;
            }
            DataInputStream reply = exchange(message);
            int responseTag = reply.readUnsignedByte();
            if (responseTag == 0x83 || (responseTag == 0x81 && tag != 3)) {
                readFinalField(reply);
                return responseTag == 0x81 ? Status.OK : Status.ERROR;
            }
            if (responseTag == 0x82 && tag == 3) {
                int present = reply.readUnsignedByte();
                if (present == 0 && reply.available() == 0) {
                    return Status.NOT_FOUND;
                }
                if (present == 1) {
                    byte[] found = readFinalField(reply);
                    if (result != null) {
                        result.put(FIELD, new ByteArrayByteIterator(found));
                    }
                    return Status.OK;
                }
            }
            throw new IOException("unexpected kvraft response");
        } catch (IOException error) {
            // The next operation reconnects. A failed write may have committed.
            closeConnection();
            return Status.SERVICE_UNAVAILABLE;
        }
    }

    private DataInputStream exchange(ByteArrayOutputStream message) throws IOException {
        long started = System.nanoTime();
        if (socket != null && started - lastActivityNanos >= IDLE_RECONNECT_NANOS) {
            closeConnection();
        }
        if (socket == null) {
            connect();
        }
        lastActivityNanos = started;
        output.writeInt(message.size());
        message.writeTo(output);
        output.flush();
        int length = input.readInt();
        if (length <= 0 || length > MAX_FRAME_BYTES) {
            throw new IOException("invalid response frame length");
        }
        byte[] payload = new byte[length];
        input.readFully(payload);
        return new DataInputStream(new ByteArrayInputStream(payload));
    }

    private static byte[] tablePrefix(String table) {
        byte[] tableBytes = table.getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(NAMESPACE.length + Integer.BYTES + tableBytes.length)
                .put(NAMESPACE)
                .putInt(tableBytes.length).put(tableBytes).array();
    }

    private static byte[] wireKey(byte[] prefix, String key) {
        byte[] suffix = key.getBytes(StandardCharsets.UTF_8);
        byte[] full = Arrays.copyOf(prefix, prefix.length + suffix.length);
        System.arraycopy(suffix, 0, full, prefix.length, suffix.length);
        return full;
    }

    private static void writeBytes(DataOutputStream target, byte[] bytes) throws IOException {
        target.writeInt(bytes.length);
        target.write(bytes);
    }

    private static byte[] readFinalField(DataInputStream source) throws IOException {
        byte[] value = readBytes(source);
        if (source.available() != 0) {
            throw new IOException("trailing bytes in response");
        }
        return value;
    }

    private static byte[] readBytes(DataInputStream source) throws IOException {
        int length = source.readInt();
        if (length < 0 || length > source.available()) {
            throw new IOException("invalid field length in response");
        }
        return source.readNBytes(length);
    }
}
