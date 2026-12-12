package raft;

import java.util.List;

/** Everything Raft must not forget across a crash. Every method is durable when it returns. */
public interface Storage {
    long term();
    int votedFor();
    void saveVote(long term, int votedFor);

    long snapshotIndex();
    long snapshotTerm();
    byte[] snapshot();

    long lastIndex();
    /** Valid for snapshotIndex() <= index <= lastIndex(). */
    long termAt(long index);
    /** Valid for snapshotIndex() < index <= lastIndex(). */
    Entry entry(long index);

    void append(List<Entry> entries);
    /** Removes this index and everything after it. */
    void truncateFrom(long index);
    /** Replaces the log up to index with a snapshot. Later entries survive only if they still match. */
    void saveSnapshot(long index, long term, byte[] data);
}
