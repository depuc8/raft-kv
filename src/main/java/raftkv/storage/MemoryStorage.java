package raftkv.storage;

import raftkv.proto.LogEntry;

import java.util.ArrayList;
import java.util.List;

/**
 * In-memory storage for simulated clusters, with crash semantics: a crash
 * ({@link #crash()}) throws away every log mutation made since the last
 * {@link LogStore#sync()}, exactly as losing the page cache would. Term, vote
 * and snapshots are durable on save, as with the file implementation.
 *
 * <p>The object outlives a simulated process: the harness hands the same
 * instance to the restarted node.
 */
public final class MemoryStorage {

    private long term;
    private int votedFor = -1;
    private Snapshot snapshot = Snapshot.EMPTY;

    private final MemLog log = new MemLog();
    private boolean syncEnabled = true;

    public RaftStorage open() {
        return new RaftStorage(new MetaStore() {
            @Override
            public long term() {
                return term;
            }

            @Override
            public int votedFor() {
                return votedFor;
            }

            @Override
            public void save(long t, int v) {
                term = t;
                votedFor = v;
            }
        }, log, new SnapshotStore() {
            @Override
            public Snapshot load() {
                return snapshot;
            }

            @Override
            public void save(Snapshot s) {
                if (s.index() > snapshot.index()) {
                    snapshot = s;
                }
            }
        });
    }

    /** Bug injection: sync() becomes a no-op, so a crash loses "durable" entries. */
    public void setSyncEnabled(boolean on) {
        syncEnabled = on;
    }

    /** Simulated power loss: revert the log to its last synced state. */
    public void crash() {
        log.revert();
    }

    public LogStore log() {
        return log;
    }

    private final class MemLog implements LogStore {
        private long baseIndex;
        private long baseTerm;
        private ArrayList<LogEntry> entries = new ArrayList<>();
        private long bytes;

        // durable image
        private long dBaseIndex;
        private long dBaseTerm;
        private ArrayList<LogEntry> dEntries = new ArrayList<>();
        private boolean dirty;

        @Override
        public long snapshotIndex() {
            return baseIndex;
        }

        @Override
        public long snapshotTerm() {
            return baseTerm;
        }

        @Override
        public long lastIndex() {
            return baseIndex + entries.size();
        }

        @Override
        public long term(long index) {
            if (index == baseIndex) {
                return baseTerm;
            }
            return entry(index).getTerm();
        }

        @Override
        public LogEntry entry(long index) {
            if (index <= baseIndex || index > lastIndex()) {
                throw new IndexOutOfBoundsException("index " + index + " not in (" + baseIndex + ", " + lastIndex() + "]");
            }
            return entries.get((int) (index - baseIndex - 1));
        }

        @Override
        public List<LogEntry> entries(long from, long to, int maxCount, long maxBytes) {
            List<LogEntry> out = new ArrayList<>();
            long size = 0;
            for (long i = from; i <= to && out.size() < maxCount; i++) {
                LogEntry e = entry(i);
                size += e.getSerializedSize();
                if (!out.isEmpty() && size > maxBytes) {
                    break;
                }
                out.add(e);
            }
            return out;
        }

        @Override
        public void append(List<LogEntry> es) {
            for (LogEntry e : es) {
                if (e.getIndex() != lastIndex() + 1) {
                    throw new IllegalArgumentException("append gap: " + e.getIndex() + " after " + lastIndex());
                }
                entries.add(e);
                bytes += e.getSerializedSize();
            }
            dirty |= !es.isEmpty();
        }

        @Override
        public void truncateFrom(long index) {
            if (index <= baseIndex) {
                throw new IllegalArgumentException("truncate into snapshot: " + index);
            }
            while (lastIndex() >= index) {
                bytes -= entries.remove(entries.size() - 1).getSerializedSize();
            }
            dirty = true;
        }

        @Override
        public void sync() {
            if (!syncEnabled || !dirty) {
                return;
            }
            dBaseIndex = baseIndex;
            dBaseTerm = baseTerm;
            dEntries = new ArrayList<>(entries);
            dirty = false;
        }

        @Override
        public void compact(long index, long term) {
            if (index <= baseIndex) {
                return;
            }
            if (index <= lastIndex() && term(index) == term) {
                entries = new ArrayList<>(entries.subList((int) (index - baseIndex), entries.size()));
            } else {
                entries = new ArrayList<>();
            }
            baseIndex = index;
            baseTerm = term;
            bytes = entries.stream().mapToLong(LogEntry::getSerializedSize).sum();
            // compaction is durable on return; it implies the log content it kept is durable too
            // only if it was synced before, so compact the durable image the same way.
            if (index <= dBaseIndex + dEntries.size() && index > dBaseIndex
                    && dEntries.get((int) (index - dBaseIndex - 1)).getTerm() == term) {
                dEntries = new ArrayList<>(dEntries.subList((int) (index - dBaseIndex), dEntries.size()));
            } else {
                dEntries = new ArrayList<>();
            }
            dBaseIndex = index;
            dBaseTerm = term;
        }

        @Override
        public long sizeBytes() {
            return bytes;
        }

        void revert() {
            baseIndex = dBaseIndex;
            baseTerm = dBaseTerm;
            entries = new ArrayList<>(dEntries);
            bytes = entries.stream().mapToLong(LogEntry::getSerializedSize).sum();
            dirty = false;
        }
    }
}
