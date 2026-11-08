package raftkv.storage;

/** Durable currentTerm and votedFor. {@link #save} returns only after fsync. */
public interface MetaStore extends AutoCloseable {
    long term();

    /** -1 if no vote in the current term. */
    int votedFor();

    void save(long term, int votedFor);

    @Override
    default void close() {}
}
