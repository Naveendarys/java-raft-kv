package raft;

import java.io.*;
import java.util.*;

/** The RPCs of the Raft paper, sent as one way messages so they can be delayed, lost or reordered. */
public sealed interface Message {
    int from();
    long term();

    /** pre = true is a PreVote: "would you vote for me?", which changes no state on either side. */
    record VoteRequest(int from, long term, long lastIndex, long lastTerm, boolean pre) implements Message { }

    record VoteReply(int from, long term, boolean granted, boolean pre) implements Message { }

    record Append(int from, long term, long prevIndex, long prevTerm, List<Entry> entries, long commit)
            implements Message { }

    /** On success, index is the last replicated entry. On failure, it is where the leader should retry. */
    record AppendReply(int from, long term, boolean success, long index) implements Message { }

    record Snapshot(int from, long term, long index, long snapshotTerm, byte[] data) implements Message { }

    static void write(DataOutputStream out, Message m) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream d = new DataOutputStream(bytes);
        d.writeByte(m instanceof VoteRequest ? 1 : m instanceof VoteReply ? 2 : m instanceof Append ? 3
                : m instanceof AppendReply ? 4 : 5);
        d.writeInt(m.from());
        d.writeLong(m.term());
        switch (m) {
            case VoteRequest v -> {
                d.writeLong(v.lastIndex());
                d.writeLong(v.lastTerm());
                d.writeBoolean(v.pre());
            }
            case VoteReply v -> {
                d.writeBoolean(v.granted());
                d.writeBoolean(v.pre());
            }
            case Append a -> {
                d.writeLong(a.prevIndex());
                d.writeLong(a.prevTerm());
                d.writeLong(a.commit());
                d.writeInt(a.entries().size());
                for (Entry e : a.entries()) {
                    d.writeLong(e.term());
                    d.writeInt(e.command().length);
                    d.write(e.command());
                }
            }
            case AppendReply a -> {
                d.writeBoolean(a.success());
                d.writeLong(a.index());
            }
            case Snapshot s -> {
                d.writeLong(s.index());
                d.writeLong(s.snapshotTerm());
                d.writeInt(s.data().length);
                d.write(s.data());
            }
        }
        out.writeInt(bytes.size());
        bytes.writeTo(out);
        out.flush();
    }

    int MAX_FRAME = 64 * 1024 * 1024;

    static Message read(DataInputStream in) throws IOException {
        int size = in.readInt();
        if (size < 13 || size > MAX_FRAME) throw new IOException("bad frame size " + size);
        DataInputStream d = new DataInputStream(new ByteArrayInputStream(in.readNBytes(size)));
        int type = d.readByte();
        int from = d.readInt();
        long term = d.readLong();
        switch (type) {
            case 1:
                return new VoteRequest(from, term, d.readLong(), d.readLong(), d.readBoolean());
            case 2:
                return new VoteReply(from, term, d.readBoolean(), d.readBoolean());
            case 3: {
                long prevIndex = d.readLong(), prevTerm = d.readLong(), commit = d.readLong();
                int n = d.readInt();
                List<Entry> entries = new ArrayList<>();
                for (int i = 0; i < n; i++) {
                    long t = d.readLong();
                    entries.add(new Entry(t, bytes(d)));
                }
                return new Append(from, term, prevIndex, prevTerm, entries, commit);
            }
            case 4:
                return new AppendReply(from, term, d.readBoolean(), d.readLong());
            case 5:
                return new Snapshot(from, term, d.readLong(), d.readLong(), bytes(d));
            default:
                throw new IOException("unknown message type " + type);
        }
    }

    private static byte[] bytes(DataInputStream d) throws IOException {
        int n = d.readInt();
        if (n < 0 || n > d.available()) throw new IOException("bad length " + n);
        return d.readNBytes(n);
    }
}
