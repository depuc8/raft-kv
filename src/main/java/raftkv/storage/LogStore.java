package raftkv.storage;

import raftkv.proto.LogEntry;

import java.util.List;

/**
 * The Raft log. Indexes start at 1. Entries up to {@link #snapshotIndex()} have
 * been compacted into a snapshot; the log still answers {@code term(snapshotIndex)}.
 *
 * <p>Mutations are buffered until {@link #sync()}, which must make them durable
 * (fsync). {@link #compact} and {@link #reset} are durable on return.
 */
public interface LogStore extends AutoCloseable {

    long snapshotIndex();

    long snapshotTerm();

    default long firstIndex() {
        return snapshotIndex() + 1;
    }

    long lastIndex();

    default long lastTerm() {
        return term(lastIndex());
    }

    /** Term of entry {@code index}, for snapshotIndex <= index <= lastIndex. */
    long term(long index);

    LogEntry entry(long index);

    /** Entries in [from, to] (inclusive), at most {@code maxCount} and roughly {@code maxBytes}. */
    List<LogEntry> entries(long from, long to, int maxCount, long maxBytes);

    /** Append entries; the first must have index lastIndex()+1. */
    void append(List<LogEntry> entries);

    /** Remove entries with index >= {@code index} (index > snapshotIndex). */
    void truncateFrom(long index);

    /** Make all buffered mutations durable. */
    void sync();

    /**
     * Discard entries up to and including {@code index}, which becomes the new
     * snapshot point with {@code term}. If {@code index} is beyond the end of the
     * log or its term differs, the whole log is discarded.
     */
    void compact(long index, long term);

    /** Approximate bytes of entries held. */
    long sizeBytes();

    @Override
    default void close() {}
}
