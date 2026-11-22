package raftkv.storage;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;

/** Opens a node's on-disk state in {@code dir}: raft.log, meta, snapshot. */
public final class FileStorage {
    private FileStorage() {}

    public static RaftStorage open(Path dir, boolean fsync) {
        try {
            Files.createDirectories(dir);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return new RaftStorage(
                new FileMetaStore(dir.resolve("meta"), fsync),
                new FileLogStore(dir.resolve("raft.log"), fsync),
                new FileSnapshotStore(dir.resolve("snapshot"), fsync));
    }
}
