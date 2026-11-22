package raftkv.storage;

import com.google.protobuf.ByteString;

import java.nio.ByteBuffer;
import java.nio.file.Path;

/**
 * The latest snapshot in one file: written to a temp file, fsynced, renamed
 * over the old one. Saves of older snapshots than the current are ignored
 * (the applier and InstallSnapshot can race).
 */
public final class FileSnapshotStore implements SnapshotStore {
    private final Path path;
    private final boolean fsync;
    private final Object writeLock = new Object();
    private volatile Snapshot current = Snapshot.EMPTY;

    public FileSnapshotStore(Path path, boolean fsync) {
        this.path = path;
        this.fsync = fsync;
        byte[] d = FileUtil.readFramed(path);
        if (d != null) {
            ByteBuffer b = ByteBuffer.wrap(d);
            long index = b.getLong();
            long term = b.getLong();
            current = new Snapshot(index, term, ByteString.copyFrom(d, 16, d.length - 16));
        }
    }

    @Override
    public Snapshot load() { // never blocks behind a write in progress
        return current;
    }

    @Override
    public void save(Snapshot s) {
        synchronized (writeLock) { // serializes writers only; readers see the old snapshot meanwhile
            if (s.index() <= current.index()) {
                return;
            }
            byte[] data = new byte[16 + s.data().size()];
            ByteBuffer.wrap(data).putLong(s.index()).putLong(s.term());
            s.data().copyTo(data, 16);
            FileUtil.atomicWrite(path, data, fsync);
            current = s;
        }
    }
}
