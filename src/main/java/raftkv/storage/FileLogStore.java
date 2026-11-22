package raftkv.storage;

import com.google.protobuf.ByteString;
import raftkv.proto.LogEntry;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32;

/**
 * Append-only log file.
 *
 * <pre>
 * header : magic u32 | version u32 | baseIndex u64 | baseTerm u64 | crc32 u32 | pad u32   (32 bytes)
 * record : length u32 | crc32 u32 | term u64 | index u64 | payload[length]
 *          crc covers term, index and payload
 * </pre>
 *
 * On open, records are read until the first short or corrupt record (a write
 * torn by a crash) and the file is truncated there. Entries are also kept in
 * memory: the log is bounded by snapshotting, so this is small.
 *
 * <p>Compaction rewrites the surviving suffix to a temp file, fsyncs it,
 * renames it over the log and fsyncs the directory.
 */
public final class FileLogStore implements LogStore {

    static final int MAGIC = 0x524c4f47; // "RLOG"
    static final int VERSION = 1;
    static final int HEADER = 32;
    static final int RECORD_HEADER = 24;
    static final int MAX_RECORD = 64 << 20;

    private final Path path;
    private final boolean fsync;
    private FileChannel ch;
    private long baseIndex;
    private long baseTerm;
    private final ArrayList<LogEntry> entries = new ArrayList<>();
    private final ArrayList<Long> offsets = new ArrayList<>();
    private long end; // file offset after last record
    private long bytes;
    private boolean truncatedSinceSync;
    private boolean dirty;
    private long recoveredTornBytes;

    public FileLogStore(Path path, boolean fsync) {
        this.path = path;
        this.fsync = fsync;
        try {
            Files.createDirectories(path.toAbsolutePath().getParent());
            if (!Files.exists(path)) {
                writeFresh(path, 0, 0, List.of());
            }
            ch = FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE);
            recover();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void recover() throws IOException {
        ByteBuffer h = ByteBuffer.allocate(HEADER);
        readFully(h, 0);
        h.flip();
        int magic = h.getInt(), version = h.getInt();
        long bi = h.getLong(), bt = h.getLong();
        int crc = h.getInt();
        if (magic != MAGIC || version != VERSION || crc != crc(h.array(), 0, 24)) {
            throw new IOException("corrupt log header in " + path);
        }
        baseIndex = bi;
        baseTerm = bt;
        long size = ch.size();
        long pos = HEADER;
        ByteBuffer rh = ByteBuffer.allocate(RECORD_HEADER);
        while (pos + RECORD_HEADER <= size) {
            rh.clear();
            readFully(rh, pos);
            rh.flip();
            int len = rh.getInt();
            int rcrc = rh.getInt();
            long term = rh.getLong();
            long index = rh.getLong();
            if (len < 0 || len > MAX_RECORD || pos + RECORD_HEADER + len > size) {
                break;
            }
            ByteBuffer payload = ByteBuffer.allocate(len);
            readFully(payload, pos + RECORD_HEADER);
            CRC32 c = new CRC32();
            c.update(rh.array(), 8, 16);
            c.update(payload.array());
            if ((int) c.getValue() != rcrc || index != baseIndex + entries.size() + 1) {
                break;
            }
            LogEntry e = LogEntry.newBuilder().setTerm(term).setIndex(index)
                    .setData(ByteString.copyFrom(payload.array())).build();
            entries.add(e);
            offsets.add(pos);
            bytes += e.getSerializedSize();
            pos += RECORD_HEADER + len;
        }
        end = pos;
        if (end < size) {
            recoveredTornBytes = size - end;
            ch.truncate(end);
            ch.force(true);
        }
    }

    private void readFully(ByteBuffer b, long pos) throws IOException {
        while (b.hasRemaining()) {
            int n = ch.read(b, pos + b.position());
            if (n < 0) {
                throw new IOException("unexpected EOF in " + path);
            }
        }
    }

    private static int crc(byte[] a, int off, int len) {
        CRC32 c = new CRC32();
        c.update(a, off, len);
        return (int) c.getValue();
    }

    private static ByteBuffer header(long baseIndex, long baseTerm) {
        ByteBuffer h = ByteBuffer.allocate(HEADER);
        h.putInt(MAGIC).putInt(VERSION).putLong(baseIndex).putLong(baseTerm);
        h.putInt(crc(h.array(), 0, 24)).putInt(0);
        h.flip();
        return h;
    }

    private static ByteBuffer encode(LogEntry e) {
        byte[] payload = e.getData().toByteArray();
        ByteBuffer b = ByteBuffer.allocate(RECORD_HEADER + payload.length);
        b.putInt(payload.length).putInt(0).putLong(e.getTerm()).putLong(e.getIndex()).put(payload);
        CRC32 c = new CRC32();
        c.update(b.array(), 8, 16 + payload.length);
        b.putInt(4, (int) c.getValue());
        b.flip();
        return b;
    }

    private void writeFresh(Path target, long bi, long bt, List<LogEntry> es) throws IOException {
        try (FileChannel out = FileChannel.open(target, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            writeAll(out, header(bi, bt));
            for (LogEntry e : es) {
                writeAll(out, encode(e));
            }
            out.force(true);
        }
    }

    private static void writeAll(FileChannel c, ByteBuffer b) throws IOException {
        while (b.hasRemaining()) {
            c.write(b);
        }
    }

    // ---- LogStore ---------------------------------------------------------

    @Override
    public synchronized long snapshotIndex() {
        return baseIndex;
    }

    @Override
    public synchronized long snapshotTerm() {
        return baseTerm;
    }

    @Override
    public synchronized long lastIndex() {
        return baseIndex + entries.size();
    }

    @Override
    public synchronized long term(long index) {
        return index == baseIndex ? baseTerm : entry(index).getTerm();
    }

    @Override
    public synchronized LogEntry entry(long index) {
        if (index <= baseIndex || index > lastIndex()) {
            throw new IndexOutOfBoundsException("index " + index + " not in (" + baseIndex + ", " + lastIndex() + "]");
        }
        return entries.get((int) (index - baseIndex - 1));
    }

    @Override
    public synchronized List<LogEntry> entries(long from, long to, int maxCount, long maxBytes) {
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
    public synchronized void append(List<LogEntry> es) {
        if (es.isEmpty()) {
            return;
        }
        try {
            int total = 0;
            ByteBuffer[] bufs = new ByteBuffer[es.size()];
            long expect = lastIndex() + 1;
            for (int i = 0; i < es.size(); i++) {
                LogEntry e = es.get(i);
                if (e.getIndex() != expect++) {
                    throw new IllegalArgumentException("append gap at " + e.getIndex());
                }
                bufs[i] = encode(e);
                total += bufs[i].remaining();
            }
            ByteBuffer all = ByteBuffer.allocate(total);
            for (ByteBuffer b : bufs) {
                all.put(b);
            }
            all.flip();
            long pos = end;
            while (all.hasRemaining()) {
                pos += ch.write(all, pos);
            }
            long off = end;
            for (int i = 0; i < es.size(); i++) {
                offsets.add(off);
                off += bufs[i].limit();
                entries.add(es.get(i));
                bytes += es.get(i).getSerializedSize();
            }
            end = pos;
            dirty = true;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public synchronized void truncateFrom(long index) {
        if (index <= baseIndex) {
            throw new IllegalArgumentException("truncate into snapshot: " + index);
        }
        if (index > lastIndex()) {
            return;
        }
        int keep = (int) (index - baseIndex - 1);
        try {
            end = offsets.get(keep);
            ch.truncate(end);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        while (entries.size() > keep) {
            bytes -= entries.remove(entries.size() - 1).getSerializedSize();
            offsets.remove(offsets.size() - 1);
        }
        truncatedSinceSync = true;
        dirty = true;
    }

    @Override
    public synchronized void sync() {
        if (!dirty) {
            return;
        }
        if (fsync) {
            try {
                ch.force(truncatedSinceSync);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
        truncatedSinceSync = false;
        dirty = false;
    }

    @Override
    public synchronized void compact(long index, long term) {
        if (index <= baseIndex) {
            return;
        }
        List<LogEntry> keep;
        if (index <= lastIndex() && term(index) == term) {
            keep = new ArrayList<>(entries.subList((int) (index - baseIndex), entries.size()));
        } else {
            keep = List.of();
        }
        try {
            Path tmp = path.resolveSibling(path.getFileName() + ".tmp");
            writeFresh(tmp, index, term, keep);
            ch.close();
            Files.move(tmp, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            FileUtil.fsyncDir(path.toAbsolutePath().getParent());
            ch = FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE);
            baseIndex = index;
            baseTerm = term;
            entries.clear();
            offsets.clear();
            bytes = 0;
            long off = HEADER;
            for (LogEntry e : keep) {
                entries.add(e);
                offsets.add(off);
                off += RECORD_HEADER + e.getData().size();
                bytes += e.getSerializedSize();
            }
            end = off;
            dirty = false;
            truncatedSinceSync = false;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public synchronized long sizeBytes() {
        return bytes;
    }

    /** Bytes discarded at open because of a torn or corrupt tail. */
    public long recoveredTornBytes() {
        return recoveredTornBytes;
    }

    @Override
    public synchronized void close() {
        try {
            ch.close();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
