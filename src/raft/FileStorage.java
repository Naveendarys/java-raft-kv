package raft;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.*;
import java.util.zip.CRC32;

import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;
import static java.nio.file.StandardCopyOption.REPLACE_EXISTING;
import static java.nio.file.StandardOpenOption.*;

/**
 * Durable storage in three files. "vote" and "snapshot" are replaced atomically. "log" is append
 * only; each record carries its index and a CRC, so a torn write after a crash is detected and cut.
 */
public final class FileStorage extends MemoryStorage implements Closeable {
    private final Path dir;
    private final List<Long> offsets = new ArrayList<>(); // file position of each entry in memory
    private FileChannel channel;

    public FileStorage(Path dir) {
        this.dir = dir;
        try {
            Files.createDirectories(dir);
            loadVote();
            loadSnapshot();
            loadLog();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void loadVote() throws IOException {
        Path p = dir.resolve("vote");
        if (!Files.exists(p)) return;
        ByteBuffer b = ByteBuffer.wrap(Files.readAllBytes(p));
        term = b.getLong();
        votedFor = b.getInt();
    }

    private void loadSnapshot() throws IOException {
        Path p = dir.resolve("snapshot");
        if (!Files.exists(p)) return;
        byte[] all = Files.readAllBytes(p);
        ByteBuffer b = ByteBuffer.wrap(all);
        snapshotIndex = b.getLong();
        snapshotTerm = b.getLong();
        snapshot = Arrays.copyOfRange(all, 16, all.length);
    }

    private void loadLog() throws IOException {
        channel = FileChannel.open(dir.resolve("log"), CREATE, READ, WRITE);
        ByteBuffer file = ByteBuffer.wrap(Files.readAllBytes(dir.resolve("log")));
        int good = 0;
        while (file.remaining() >= 8) {
            int size = file.getInt();
            int crc = file.getInt();
            if (size < 16 || size > file.remaining()) break;
            byte[] body = new byte[size];
            file.get(body);
            if (crc != crc(body)) break;
            ByteBuffer b = ByteBuffer.wrap(body);
            long index = b.getLong(), entryTerm = b.getLong();
            byte[] command = new byte[b.remaining()];
            b.get(command);
            if (index > snapshotIndex) { // older records are already covered by the snapshot
                if (index != lastIndex() + 1) break;
                offsets.add((long) good);
                log.add(new Entry(entryTerm, command));
            }
            good = file.position();
        }
        channel.truncate(good);
        channel.position(good);
    }

    @Override
    public void saveVote(long term, int votedFor) {
        replace("vote", ByteBuffer.allocate(12).putLong(term).putInt(votedFor).array());
        super.saveVote(term, votedFor);
    }

    @Override
    public void append(List<Entry> entries) {
        try {
            for (Entry e : entries) {
                long at = channel.position();
                write(channel, lastIndex() + 1, e);
                offsets.add(at);
                log.add(e);
            }
            channel.force(false);
        } catch (IOException ex) {
            throw new UncheckedIOException(ex);
        }
    }

    @Override
    public void truncateFrom(long index) {
        if (index > lastIndex()) return;
        int from = (int) (index - snapshotIndex - 1);
        super.truncateFrom(index);
        try {
            channel.truncate(offsets.get(from));
            channel.position(offsets.get(from));
            channel.force(true);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        offsets.subList(from, offsets.size()).clear();
    }

    @Override
    public void saveSnapshot(long index, long term, byte[] data) {
        if (index <= snapshotIndex) return;
        replace("snapshot", ByteBuffer.allocate(16 + data.length).putLong(index).putLong(term).put(data).array());
        super.saveSnapshot(index, term, data);
        try {
            // rewrite the log with only the surviving entries, then swap it in atomically
            Path tmp = dir.resolve("log.tmp");
            offsets.clear();
            try (FileChannel out = FileChannel.open(tmp, CREATE, WRITE, TRUNCATE_EXISTING)) {
                long i = snapshotIndex;
                for (Entry e : log) {
                    offsets.add(out.position());
                    write(out, ++i, e);
                }
                out.force(true);
            }
            channel.close();
            Files.move(tmp, dir.resolve("log"), ATOMIC_MOVE, REPLACE_EXISTING);
            channel = FileChannel.open(dir.resolve("log"), READ, WRITE);
            channel.position(channel.size());
            syncDirectory();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static void write(FileChannel out, long index, Entry e) throws IOException {
        byte[] body = ByteBuffer.allocate(16 + e.command().length)
                .putLong(index).putLong(e.term()).put(e.command()).array();
        ByteBuffer record = ByteBuffer.allocate(8 + body.length).putInt(body.length).putInt(crc(body)).put(body);
        record.flip();
        while (record.hasRemaining()) out.write(record);
    }

    private static int crc(byte[] data) {
        CRC32 c = new CRC32();
        c.update(data);
        return (int) c.getValue();
    }

    private void replace(String name, byte[] content) {
        try {
            Path tmp = dir.resolve(name + ".tmp");
            try (FileChannel out = FileChannel.open(tmp, CREATE, WRITE, TRUNCATE_EXISTING)) {
                ByteBuffer b = ByteBuffer.wrap(content);
                while (b.hasRemaining()) out.write(b);
                out.force(true);
            }
            Files.move(tmp, dir.resolve(name), ATOMIC_MOVE, REPLACE_EXISTING);
            syncDirectory();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void syncDirectory() {
        try (FileChannel d = FileChannel.open(dir, READ)) {
            d.force(true);
        } catch (IOException ignored) {
            // Windows cannot open a directory this way
        }
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }
}
