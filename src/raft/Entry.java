package raft;

/** One log entry. An empty command is the no-op a new leader appends. */
public record Entry(long term, byte[] command) { }
