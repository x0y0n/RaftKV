package raftkv.sim;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.ReadableByteChannel;
import java.nio.channels.WritableByteChannel;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

/**
 * A file in memory that behaves like a real disk with a cache. Reads see every write, but only {@link #force}
 * makes writes safe. {@link #losePower} throws away what was not forced, completely or partly.
 *
 * <p>The real {@code LogFile} runs on top of it, so its recovery code is part of every simulated crash.
 */
final class SimDisk extends FileChannel {

    /** A growing byte array. */
    private static final class Content {
        private byte[] bytes = new byte[256];
        private int size;

        void write(int position, byte[] data) {
            int end = position + data.length;
            if (end > bytes.length) {
                bytes = Arrays.copyOf(bytes, Math.max(end, bytes.length * 2));
            }
            System.arraycopy(data, 0, bytes, position, data.length);
            size = Math.max(size, end);
        }

        void truncate(int newSize) {
            if (newSize < size) {
                Arrays.fill(bytes, newSize, size, (byte) 0);
                size = newSize;
            }
        }

        Content copy() {
            Content copy = new Content();
            copy.bytes = bytes.clone();
            copy.size = size;
            return copy;
        }
    }

    private sealed interface Change {}

    private record Write(int position, byte[] data) implements Change {}

    private record Truncate(int size) implements Change {}

    /** What a program can read, including the cache of the operating system. */
    private Content visible = new Content();
    /** What survives a power failure for certain. */
    private Content safe = new Content();
    /** Changes that are visible but not safe yet. */
    private final List<Change> unsafe = new ArrayList<>();

    private long position;
    boolean failNextForce;

    // Counters, so that tests can prove that these cases really happened.
    int lostWrites;
    int partlyLostWrites;

    /** The power fails: each change that was not forced survives completely, partly or not at all. */
    void losePower(Random random) {
        for (Change change : unsafe) {
            int fate = random.nextInt(4);
            switch (change) {
                case Truncate truncate -> {
                    if (fate % 2 == 0) {
                        safe.truncate(truncate.size());
                    }
                }
                case Write write -> {
                    int length = write.data().length;
                    int kept = random.nextInt(length + 1);
                    switch (fate) {
                        case 0 -> lostWrites++;
                        case 1 -> safe.write(write.position(), write.data());
                        case 2 -> {
                            partlyLostWrites++;
                            safe.write(write.position(), Arrays.copyOf(write.data(), kept));
                        }
                        default -> {
                            // The file has its new size, but the end was never written and contains zeros.
                            partlyLostWrites++;
                            safe.write(write.position(), Arrays.copyOf(Arrays.copyOf(write.data(), kept), length));
                        }
                    }
                }
            }
        }
        unsafe.clear();
        visible = safe.copy();
    }

    @Override
    public void force(boolean metaData) throws IOException {
        if (failNextForce) {
            failNextForce = false;
            throw new IOException("crashed before the fsync finished");
        }
        for (Change change : unsafe) {
            switch (change) {
                case Write write -> safe.write(write.position(), write.data());
                case Truncate truncate -> safe.truncate(truncate.size());
            }
        }
        unsafe.clear();
    }

    @Override
    public int write(ByteBuffer src, long at) {
        byte[] data = new byte[src.remaining()];
        src.get(data);
        visible.write((int) at, data);
        unsafe.add(new Write((int) at, data));
        return data.length;
    }

    @Override
    public FileChannel truncate(long size) {
        visible.truncate((int) size);
        unsafe.add(new Truncate((int) size));
        return this;
    }

    @Override
    public int read(ByteBuffer dst, long at) {
        int length = Math.min(dst.remaining(), visible.size - (int) at);
        if (length <= 0) {
            return -1;
        }
        dst.put(visible.bytes, (int) at, length);
        return length;
    }

    @Override
    public int read(ByteBuffer dst) {
        int length = read(dst, position);
        position += Math.max(length, 0);
        return length;
    }

    @Override
    public long position() {
        return position;
    }

    @Override
    public FileChannel position(long newPosition) {
        position = newPosition;
        return this;
    }

    @Override
    public long size() {
        return visible.size;
    }

    @Override
    public FileLock tryLock(long start, long size, boolean shared) {
        return new FileLock(this, start, size, shared) {
            @Override
            public boolean isValid() {
                return true;
            }

            @Override
            public void release() {}
        };
    }

    @Override
    protected void implCloseChannel() {}

    // LogFile does not use the methods below. If that changes, the tests must notice.

    @Override
    public int write(ByteBuffer src) {
        throw new UnsupportedOperationException();
    }

    @Override
    public long write(ByteBuffer[] srcs, int offset, int length) {
        throw new UnsupportedOperationException();
    }

    @Override
    public long read(ByteBuffer[] dsts, int offset, int length) {
        throw new UnsupportedOperationException();
    }

    @Override
    public long transferTo(long start, long count, WritableByteChannel target) {
        throw new UnsupportedOperationException();
    }

    @Override
    public long transferFrom(ReadableByteChannel src, long start, long count) {
        throw new UnsupportedOperationException();
    }

    @Override
    public MappedByteBuffer map(MapMode mode, long start, long size) {
        throw new UnsupportedOperationException();
    }

    @Override
    public FileLock lock(long start, long size, boolean shared) {
        throw new UnsupportedOperationException();
    }
}
