package raftkv.raft;

import com.google.protobuf.ByteString;

/**
 * The replicated application. Raft hands it committed entries strictly in log
 * order, from a single applier thread, so implementations need no locking of
 * their own for apply/snapshot/restore.
 */
public interface StateMachine {

    /** Apply the command committed at {@code index}; returns the result for the waiting client. */
    Object apply(long index, ByteString command);

    /** Serialize the whole state (including client sessions). */
    ByteString takeSnapshot();

    /** Replace the whole state with a snapshot produced by {@link #takeSnapshot()}. */
    void restoreSnapshot(ByteString snapshot);
}
