package raftkv.storage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.ReadableByteChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/** A real file that records every write and fsync and can fail on purpose. */
public final class FaultyChannel extends FileChannel {

    public volatile boolean failWrites;
    public volatile boolean failFsync;
    /** Small values force the caller to handle partial writes. */
    public volatile int maxBytesPerWrite = Integer.MAX_VALUE;
    /** Every attempt: "write POSITION LENGTH", "fsync" or "truncate SIZE". */
    public final List<String> operations = new CopyOnWriteArrayList<>();

    private final FileChannel file;

    public FaultyChannel(Path path) throws IOException {
        file = FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
    }

    public LogFile openLog() throws IOException {
        return new LogFile(this);
    }

    public long fsyncs() {
        return operations.stream().filter("fsync"::equals).count();
    }

    private int write(ByteBuffer src, long position, boolean movePosition) throws IOException {
        operations.add("write " + position + " " + src.remaining());
        if (failWrites) {
            throw new IOException("simulated write error");
        }
        int length = Math.min(src.remaining(), maxBytesPerWrite);
        ByteBuffer part = src.slice(src.position(), length);
        int written = movePosition ? file.write(part) : file.write(part, position);
        src.position(src.position() + written);
        return written;
    }

    @Override
    public int write(ByteBuffer src) throws IOException {
        return write(src, file.position(), true);
    }

    @Override
    public int write(ByteBuffer src, long position) throws IOException {
        return write(src, position, false);
    }

    @Override
    public void force(boolean metaData) throws IOException {
        operations.add("fsync");
        if (failFsync) {
            throw new IOException("simulated fsync error");
        }
        file.force(metaData);
    }

    @Override
    public FileChannel truncate(long size) throws IOException {
        operations.add("truncate " + size);
        file.truncate(size);
        return this;
    }

    @Override
    public int read(ByteBuffer dst) throws IOException {
        return file.read(dst);
    }

    @Override
    public int read(ByteBuffer dst, long position) throws IOException {
        return file.read(dst, position);
    }

    @Override
    public long read(ByteBuffer[] dsts, int offset, int length) throws IOException {
        return file.read(dsts, offset, length);
    }

    @Override
    public long position() throws IOException {
        return file.position();
    }

    @Override
    public FileChannel position(long newPosition) throws IOException {
        file.position(newPosition);
        return this;
    }

    @Override
    public long size() throws IOException {
        return file.size();
    }

    @Override
    public FileLock lock(long position, long size, boolean shared) throws IOException {
        return file.lock(position, size, shared);
    }

    @Override
    public FileLock tryLock(long position, long size, boolean shared) throws IOException {
        return file.tryLock(position, size, shared);
    }

    @Override
    protected void implCloseChannel() throws IOException {
        file.close();
    }

    // LogFile does not use the methods below. If that changes, the tests must notice.

    @Override
    public long write(ByteBuffer[] srcs, int offset, int length) {
        throw new UnsupportedOperationException();
    }

    @Override
    public long transferTo(long position, long count, WritableByteChannel target) {
        throw new UnsupportedOperationException();
    }

    @Override
    public long transferFrom(ReadableByteChannel src, long position, long count) {
        throw new UnsupportedOperationException();
    }

    @Override
    public MappedByteBuffer map(MapMode mode, long position, long size) {
        throw new UnsupportedOperationException();
    }
}
