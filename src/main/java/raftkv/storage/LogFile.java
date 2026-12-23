package raftkv.storage;

import java.io.BufferedInputStream;
import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32C;
import raftkv.raft.LogEntry;
import raftkv.raft.LogRecord;

/**
 * The log on disk. Every {@link #append} writes one frame and syncs it:
 * {@code magic(4) | length(4) | CRC32C of length and payload(4) | payload}.
 *
 * <p>Because a frame is only started after the previous one was synced, a crash can only damage the last
 * frame. Not thread-safe: only the log-writer thread uses it after the start.
 */
public final class LogFile implements Closeable {

    /** The first byte never occurs in UTF-8, so the text of a client can never look like a frame. */
    private static final int MAGIC = 0xFF524B56;
    private static final int HEADER_BYTES = 12;

    private final FileChannel channel;
    private final RecoveredLog recovered;
    private long end;

    /** Opens or creates the log in this directory and recovers its content. */
    public static LogFile open(Path directory) throws IOException {
        Path absolute = directory.toAbsolutePath();
        createDurably(absolute);
        FileChannel channel = FileChannel.open(
                absolute.resolve("raft.log"),
                StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
        try {
            LogFile log = new LogFile(channel);
            syncDirectory(absolute);
            return log;
        } catch (IOException | RuntimeException e) {
            channel.close();
            throw e;
        }
    }

    LogFile(FileChannel channel) throws IOException {
        this.channel = channel;
        lock();
        this.recovered = recover();
    }

    public RecoveredLog recovered() {
        return recovered;
    }

    /**
     * Writes the records as one frame and returns after they are on disk. After an exception the state of the
     * file is unknown: the caller must stop the node and must not call this method again.
     */
    public void append(List<LogRecord> records) throws IOException {
        byte[] payload = RecordCodec.encode(records);
        writeFrame(payload, end);
        channel.force(true);
        end += HEADER_BYTES + payload.length;
    }

    private void lock() throws IOException {
        boolean locked;
        try {
            locked = channel.tryLock() != null;
        } catch (OverlappingFileLockException lockedByThisProcess) {
            locked = false;
        }
        if (!locked) {
            throw new IOException("the data directory is already in use by another node");
        }
    }

    private RecoveredLog recover() throws IOException {
        long size = channel.size();
        LogRecord.State state = new LogRecord.State(0, LogRecord.NO_VOTE);
        List<LogEntry> entries = new ArrayList<>();
        byte[] lastPayload = null;
        for (byte[] payload = readFrame(end); payload != null; payload = readFrame(end)) {
            for (LogRecord record : RecordCodec.decode(payload)) {
                switch (record) {
                    case LogRecord.State newer -> state = newer;
                    case LogRecord.Entry(LogEntry entry) -> replaceFrom(entries, entry);
                }
            }
            end += HEADER_BYTES + payload.length;
            lastPayload = payload;
        }

        if (end < size) {
            if (validFrameAfter(end)) {
                throw new CorruptLogException("raft.log is damaged at byte " + end
                        + " and valid data follows. Not starting, because repairing it would lose acknowledged writes");
            }
            channel.truncate(end); // a torn last write: it was never synced, so never acknowledged
        }
        if (lastPayload != null) {
            // The last frame may have been read from the operating system's cache without being on disk.
            writeFrame(lastPayload, end - HEADER_BYTES - lastPayload.length);
        }
        if (size > 0) {
            channel.force(true);
        }
        return new RecoveredLog(state.term(), state.votedFor(), entries, size - end);
    }

    private static void replaceFrom(List<LogEntry> entries, LogEntry entry) throws CorruptLogException {
        if (entry.index() < 1 || entry.index() > entries.size() + 1) {
            throw new CorruptLogException("entry " + entry.index() + " follows entry " + entries.size());
        }
        entries.subList((int) entry.index() - 1, entries.size()).clear();
        entries.add(entry);
    }

    private void writeFrame(byte[] payload, long position) throws IOException {
        ByteBuffer frame = ByteBuffer.allocate(HEADER_BYTES + payload.length)
                .putInt(MAGIC)
                .putInt(payload.length)
                .putInt(checksum(payload))
                .put(payload)
                .flip();
        while (frame.hasRemaining()) {
            position += channel.write(frame, position);
        }
    }

    /** Returns the payload of the frame at this position, or null if there is no complete and valid frame. */
    private byte[] readFrame(long position) throws IOException {
        long remaining = channel.size() - position - HEADER_BYTES;
        if (remaining < 0) {
            return null;
        }
        ByteBuffer header = read(position, HEADER_BYTES);
        int magic = header.getInt();
        int length = header.getInt();
        int checksum = header.getInt();
        if (magic != MAGIC || length < 0 || length > remaining) {
            return null;
        }
        byte[] payload = read(position + HEADER_BYTES, length).array();
        return checksum(payload) == checksum ? payload : null;
    }

    private ByteBuffer read(long position, int length) throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(length);
        while (buffer.hasRemaining()) {
            if (channel.read(buffer, position + buffer.position()) < 0) {
                throw new IOException("raft.log became shorter while reading it");
            }
        }
        return buffer.flip();
    }

    private static int checksum(byte[] payload) {
        CRC32C crc = new CRC32C();
        crc.update(ByteBuffer.allocate(Integer.BYTES).putInt(payload.length).flip());
        crc.update(payload);
        return (int) crc.getValue();
    }

    /** Looks for a valid frame that starts at any byte after {@code start}. */
    private boolean validFrameAfter(long start) throws IOException {
        channel.position(start + 1);
        InputStream in = new BufferedInputStream(Channels.newInputStream(channel)); // must not close the channel
        int lastFourBytes = 0;
        long position = start + 1;
        for (int b = in.read(); b >= 0; b = in.read()) {
            lastFourBytes = lastFourBytes << 8 | b;
            position++;
            if (lastFourBytes == MAGIC && readFrame(position - Integer.BYTES) != null) {
                return true;
            }
        }
        return false;
    }

    /** A new directory survives a power failure only after its parent directory is synced. */
    private static void createDurably(Path directory) throws IOException {
        if (!Files.isDirectory(directory)) {
            createDurably(directory.getParent());
            Files.createDirectory(directory);
            syncDirectory(directory.getParent());
        }
    }

    private static void syncDirectory(Path directory) throws IOException {
        if (File.separatorChar == '\\') {
            return; // Windows cannot sync directories
        }
        try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
            channel.force(true);
        }
    }

    /** Also releases the lock. */
    @Override
    public void close() throws IOException {
        channel.close();
    }
}
