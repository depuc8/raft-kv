package raftkv.storage;

import java.nio.ByteBuffer;
import java.nio.file.Path;

/** currentTerm and votedFor in one small file, replaced atomically on every change. */
public final class FileMetaStore implements MetaStore {
    private final Path path;
    private final boolean fsync;
    private long term;
    private int votedFor = -1;

    public FileMetaStore(Path path, boolean fsync) {
        this.path = path;
        this.fsync = fsync;
        byte[] d = FileUtil.readFramed(path);
        if (d != null) {
            ByteBuffer b = ByteBuffer.wrap(d);
            term = b.getLong();
            votedFor = b.getInt();
        }
    }

    @Override
    public synchronized long term() {
        return term;
    }

    @Override
    public synchronized int votedFor() {
        return votedFor;
    }

    @Override
    public synchronized void save(long term, int votedFor) {
        if (term == this.term && votedFor == this.votedFor) {
            return;
        }
        FileUtil.atomicWrite(path, ByteBuffer.allocate(12).putLong(term).putInt(votedFor).array(), fsync);
        this.term = term;
        this.votedFor = votedFor;
    }
}
