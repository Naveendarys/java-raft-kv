package raft;

import java.io.*;
import java.util.*;

/**
 * The replicated state machine. Every node applies the same commands in the same order.
 * Client id and sequence number make retries safe: a repeated command is not applied twice.
 */
public final class KvStore {
    public enum Op { PUT, GET, DELETE, CAS }

    public record Command(String client, long seq, Op op, String key, String value, String expected) {
        public byte[] encode() {
            try {
                ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                DataOutputStream d = new DataOutputStream(bytes);
                d.writeUTF(client);
                d.writeLong(seq);
                d.writeByte(op.ordinal());
                d.writeUTF(key);
                d.writeUTF(value);
                d.writeUTF(expected);
                return bytes.toByteArray();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        static Command decode(byte[] data) {
            try {
                DataInputStream d = new DataInputStream(new ByteArrayInputStream(data));
                return new Command(d.readUTF(), d.readLong(), Op.values()[d.readByte()],
                        d.readUTF(), d.readUTF(), d.readUTF());
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    /** ok is false for a missing key or a failed compare-and-set. */
    public record Result(boolean ok, String value) { }

    private record Session(long seq, Result result) { }

    private final Map<String, String> data = new TreeMap<>();
    private final Map<String, Session> sessions = new TreeMap<>();

    public Result apply(byte[] encoded) {
        Command c = Command.decode(encoded);
        boolean tracked = !c.client().isEmpty();
        if (tracked) {
            Session s = sessions.get(c.client());
            if (s != null && c.seq() <= s.seq()) return s.result();
        }
        Result result = switch (c.op()) {
            case GET -> new Result(data.containsKey(c.key()), data.getOrDefault(c.key(), ""));
            case PUT -> {
                data.put(c.key(), c.value());
                yield new Result(true, c.value());
            }
            case DELETE -> new Result(data.remove(c.key()) != null, "");
            case CAS -> {
                boolean match = c.expected().equals(data.get(c.key()));
                if (match) data.put(c.key(), c.value());
                yield new Result(match, data.getOrDefault(c.key(), ""));
            }
        };
        if (tracked) sessions.put(c.client(), new Session(c.seq(), result));
        return result;
    }

    public byte[] snapshot() {
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            DataOutputStream d = new DataOutputStream(bytes);
            d.writeInt(data.size());
            for (var e : data.entrySet()) {
                d.writeUTF(e.getKey());
                d.writeUTF(e.getValue());
            }
            d.writeInt(sessions.size()); // sessions are state too, or retries break after a snapshot
            for (var e : sessions.entrySet()) {
                d.writeUTF(e.getKey());
                d.writeLong(e.getValue().seq());
                d.writeBoolean(e.getValue().result().ok());
                d.writeUTF(e.getValue().result().value());
            }
            return bytes.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public void restore(byte[] snapshot) {
        data.clear();
        sessions.clear();
        if (snapshot.length == 0) return;
        try {
            DataInputStream d = new DataInputStream(new ByteArrayInputStream(snapshot));
            for (int n = d.readInt(); n > 0; n--) data.put(d.readUTF(), d.readUTF());
            for (int n = d.readInt(); n > 0; n--) {
                sessions.put(d.readUTF(), new Session(d.readLong(), new Result(d.readBoolean(), d.readUTF())));
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public Map<String, String> data() {
        return Collections.unmodifiableMap(data);
    }
}
