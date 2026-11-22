package raftkv.storage;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.zip.CRC32;

/** Durable file helpers: atomic replace via temp file + fsync + rename + directory fsync. */
public final class FileUtil {
    private FileUtil() {}

    /** fsync a directory so a rename inside it survives power loss. */
    public static void fsyncDir(Path dir) {
        try (FileChannel c = FileChannel.open(dir, StandardOpenOption.READ)) {
            c.force(true);
        } catch (IOException e) {
            // some filesystems refuse to open directories; nothing more we can do there
        }
    }

    /** Atomically replace {@code target} with {@code data} framed as [len u32 | crc u32 | data]. */
    public static void atomicWrite(Path target, byte[] data, boolean fsync) {
        try {
            Path tmp = target.resolveSibling(target.getFileName() + ".tmp");
            ByteBuffer b = ByteBuffer.allocate(8 + data.length);
            CRC32 c = new CRC32();
            c.update(data);
            b.putInt(data.length).putInt((int) c.getValue()).put(data).flip();
            try (FileChannel out = FileChannel.open(tmp, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                    StandardOpenOption.TRUNCATE_EXISTING)) {
                while (b.hasRemaining()) {
                    out.write(b);
                }
                if (fsync) {
                    out.force(true);
                }
            }
            Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            if (fsync) {
                fsyncDir(target.toAbsolutePath().getParent());
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Read a file written by {@link #atomicWrite}; null if missing. Throws on corruption. */
    public static byte[] readFramed(Path target) {
        try {
            if (!Files.exists(target)) {
                return null;
            }
            byte[] all = Files.readAllBytes(target);
            ByteBuffer b = ByteBuffer.wrap(all);
            int len = b.getInt();
            int crc = b.getInt();
            if (len < 0 || len != all.length - 8) {
                throw new IOException("bad length in " + target);
            }
            CRC32 c = new CRC32();
            c.update(all, 8, len);
            if ((int) c.getValue() != crc) {
                throw new IOException("bad crc in " + target);
            }
            byte[] data = new byte[len];
            b.get(data);
            return data;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
