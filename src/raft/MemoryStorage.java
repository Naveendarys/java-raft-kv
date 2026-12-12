package raft;

import java.util.*;

/** In memory log. The tests keep this object across a simulated crash, as a disk would. */
public class MemoryStorage implements Storage {
    protected long term;
    protected int votedFor = -1;
    protected long snapshotIndex, snapshotTerm;
    protected byte[] snapshot = new byte[0];
    protected final List<Entry> log = new ArrayList<>();   // log.get(0) has index snapshotIndex + 1

    public long term() { return term; }
    public int votedFor() { return votedFor; }

    public void saveVote(long term, int votedFor) {
        this.term = term;
        this.votedFor = votedFor;
    }

    public long snapshotIndex() { return snapshotIndex; }
    public long snapshotTerm() { return snapshotTerm; }
    public byte[] snapshot() { return snapshot; }
    public long lastIndex() { return snapshotIndex + log.size(); }

    public long termAt(long index) {
        return index == snapshotIndex ? snapshotTerm : entry(index).term();
    }

    public Entry entry(long index) {
        return log.get((int) (index - snapshotIndex - 1));
    }

    public void append(List<Entry> entries) {
        log.addAll(entries);
    }

    public void truncateFrom(long index) {
        if (index <= snapshotIndex) throw new IllegalStateException("cannot truncate a snapshot");
        if (index <= lastIndex()) log.subList((int) (index - snapshotIndex - 1), log.size()).clear();
    }

    public void saveSnapshot(long index, long term, byte[] data) {
        if (index <= snapshotIndex) return;
        if (index <= lastIndex() && termAt(index) == term) {
            log.subList(0, (int) (index - snapshotIndex)).clear();
        } else {
            log.clear();
        }
        snapshotIndex = index;
        snapshotTerm = term;
        snapshot = data;
    }
}
