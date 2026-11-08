package raftkv.storage;

/** Everything a Raft node keeps on disk. */
public record RaftStorage(MetaStore meta, LogStore log, SnapshotStore snapshots) implements AutoCloseable {
    @Override
    public void close() {
        log.close();
        meta.close();
        snapshots.close();
    }
}
