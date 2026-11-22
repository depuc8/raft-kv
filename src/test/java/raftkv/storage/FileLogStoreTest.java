package raftkv.storage;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import raftkv.proto.LogEntry;

import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class FileLogStoreTest {

    @TempDir
    Path dir;

    static LogEntry e(long index, long term) {
        return LogEntry.newBuilder().setIndex(index).setTerm(term)
                .setData(ByteString.copyFromUtf8("payload-" + index)).build();
    }

    static List<LogEntry> range(long from, long to, long term) {
        List<LogEntry> l = new ArrayList<>();
        for (long i = from; i <= to; i++) l.add(e(i, term));
        return l;
    }

    @Test
    void appendSyncReopen() {
        Path p = dir.resolve("raft.log");
        try (FileLogStore log = new FileLogStore(p, true)) {
            log.append(range(1, 10, 1));
            log.append(range(11, 20, 2));
            log.sync();
        }
        try (FileLogStore log = new FileLogStore(p, true)) {
            assertEquals(20, log.lastIndex());
            assertEquals(2, log.term(15));
            assertEquals(e(7, 1), log.entry(7));
            assertEquals(0, log.recoveredTornBytes());
            assertEquals(5, log.entries(3, 20, 5, Long.MAX_VALUE).size());
        }
    }

    @Test
    void truncateThenAppendSurvivesReopen() {
        Path p = dir.resolve("raft.log");
        try (FileLogStore log = new FileLogStore(p, true)) {
            log.append(range(1, 10, 1));
            log.truncateFrom(6);
            assertEquals(5, log.lastIndex());
            log.append(range(6, 8, 3));
            log.sync();
        }
        try (FileLogStore log = new FileLogStore(p, true)) {
            assertEquals(8, log.lastIndex());
            assertEquals(1, log.term(5));
            assertEquals(3, log.term(6));
        }
    }

    @Test
    void tornTailIsTruncatedOnOpen() throws Exception {
        Path p = dir.resolve("raft.log");
        try (FileLogStore log = new FileLogStore(p, true)) {
            log.append(range(1, 5, 1));
            log.sync();
        }
        long full = Files.size(p);
        // simulate a crash in the middle of writing record 5
        try (RandomAccessFile f = new RandomAccessFile(p.toFile(), "rw")) {
            f.setLength(full - 3);
        }
        try (FileLogStore log = new FileLogStore(p, true)) {
            assertEquals(4, log.lastIndex());
            assertTrue(log.recoveredTornBytes() > 0);
            log.append(range(5, 6, 2)); // the log is usable after recovery
            log.sync();
        }
        try (FileLogStore log = new FileLogStore(p, true)) {
            assertEquals(6, log.lastIndex());
            assertEquals(2, log.term(5));
        }
    }

    @Test
    void corruptRecordStopsRecoveryThere() throws Exception {
        Path p = dir.resolve("raft.log");
        long offsetOf3;
        try (FileLogStore log = new FileLogStore(p, true)) {
            log.append(range(1, 2, 1));
            log.sync();
            offsetOf3 = Files.size(p);
            log.append(range(3, 6, 1));
            log.sync();
        }
        try (RandomAccessFile f = new RandomAccessFile(p.toFile(), "rw")) {
            f.seek(offsetOf3 + FileLogStore.RECORD_HEADER + 2); // flip a payload byte of record 3
            int b = f.read();
            f.seek(offsetOf3 + FileLogStore.RECORD_HEADER + 2);
            f.write(b ^ 0xff);
        }
        try (FileLogStore log = new FileLogStore(p, true)) {
            assertEquals(2, log.lastIndex(), "everything from the bad CRC on is discarded");
            assertEquals(offsetOf3, Files.size(p));
        }
    }

    @Test
    void garbageAppendedAfterValidRecordsIsIgnored() throws Exception {
        Path p = dir.resolve("raft.log");
        try (FileLogStore log = new FileLogStore(p, true)) {
            log.append(range(1, 3, 1));
            log.sync();
        }
        Files.write(p, new byte[]{0, 0, 0, 5, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29},
                java.nio.file.StandardOpenOption.APPEND);
        try (FileLogStore log = new FileLogStore(p, true)) {
            assertEquals(3, log.lastIndex());
        }
    }

    @Test
    void compactKeepsSuffixAndBase() {
        Path p = dir.resolve("raft.log");
        try (FileLogStore log = new FileLogStore(p, true)) {
            log.append(range(1, 10, 1));
            log.sync();
            log.compact(6, 1);
            assertEquals(6, log.snapshotIndex());
            assertEquals(1, log.term(6));
            assertEquals(7, log.firstIndex());
            assertEquals(10, log.lastIndex());
            assertThrows(IndexOutOfBoundsException.class, () -> log.entry(6));
            log.append(range(11, 12, 2));
            log.sync();
        }
        try (FileLogStore log = new FileLogStore(p, true)) {
            assertEquals(6, log.snapshotIndex());
            assertEquals(12, log.lastIndex());
            assertEquals(e(8, 1), log.entry(8));
            assertTrue(log.sizeBytes() > 0);
        }
    }

    @Test
    void compactPastEndOrMismatchedTermDropsEverything() {
        Path p = dir.resolve("raft.log");
        try (FileLogStore log = new FileLogStore(p, true)) {
            log.append(range(1, 5, 1));
            log.compact(3, 9); // term mismatch: snapshot from a different history
            assertEquals(3, log.snapshotIndex());
            assertEquals(3, log.lastIndex());
            log.compact(50, 4);
            assertEquals(50, log.lastIndex());
            assertEquals(4, log.lastTerm());
        }
        try (FileLogStore log = new FileLogStore(p, true)) {
            assertEquals(50, log.snapshotIndex());
            assertEquals(0, log.sizeBytes());
        }
    }

    @Test
    void metaAndSnapshotRoundTrip() {
        FileMetaStore m = new FileMetaStore(dir.resolve("meta"), true);
        assertEquals(0, m.term());
        assertEquals(-1, m.votedFor());
        m.save(5, 2);
        FileMetaStore m2 = new FileMetaStore(dir.resolve("meta"), true);
        assertEquals(5, m2.term());
        assertEquals(2, m2.votedFor());

        FileSnapshotStore s = new FileSnapshotStore(dir.resolve("snap"), true);
        assertEquals(Snapshot.EMPTY, s.load());
        s.save(new Snapshot(10, 3, ByteString.copyFromUtf8("state")));
        s.save(new Snapshot(7, 3, ByteString.copyFromUtf8("older"))); // ignored
        FileSnapshotStore s2 = new FileSnapshotStore(dir.resolve("snap"), true);
        assertEquals(10, s2.load().index());
        assertEquals("state", s2.load().data().toStringUtf8());
    }

    @Test
    void memoryStorageCrashLosesUnsyncedWrites() {
        MemoryStorage mem = new MemoryStorage();
        LogStore log = mem.open().log();
        log.append(range(1, 5, 1));
        log.sync();
        log.append(range(6, 8, 1));
        log.truncateFrom(4);
        mem.crash();
        assertEquals(5, log.lastIndex(), "back to the synced image");
        assertEquals(1, log.term(5));
    }
}
