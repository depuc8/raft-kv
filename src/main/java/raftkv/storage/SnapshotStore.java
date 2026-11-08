package raftkv.storage;

/** Holds the latest snapshot. {@link #save} is atomic and durable on return. */
public interface SnapshotStore extends AutoCloseable {
    /** The latest snapshot, or {@link Snapshot#EMPTY}. */
    Snapshot load();

    void save(Snapshot snapshot);

    @Override
    default void close() {}
}
