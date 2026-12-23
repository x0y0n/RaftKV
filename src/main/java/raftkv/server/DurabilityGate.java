package raftkv.server;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import raftkv.raft.LogRecord;

/**
 * Collects records for the disk and holds back everything that must not be visible before they are stored.
 * Not thread-safe: only the event loop uses it.
 */
public final class DurabilityGate {

    /** Records that are written to disk together. Numbers start at 1 and are never reused. */
    public record Batch(long number, List<LogRecord> records) {}

    /** Starts writing a batch and returns immediately. {@link #batchDurable} reports the end. */
    public interface BatchWriter {
        void write(Batch batch) throws InterruptedException;
    }

    private record Held(long batch, Runnable action) {}

    private final BatchWriter writer;
    private final Queue<Held> held = new ArrayDeque<>();
    private List<LogRecord> unwritten = new ArrayList<>();
    private long nextBatch = 1;
    private long durableBatch;

    public DurabilityGate(BatchWriter writer) {
        this.writer = writer;
    }

    /** Adds a record to the next batch and returns the number of this batch. */
    public long persist(LogRecord record) {
        unwritten.add(record);
        return nextBatch;
    }

    /** Runs the action as soon as everything persisted so far is on disk, which may be now. */
    public void whenDurable(Runnable action) {
        long needed = unwritten.isEmpty() ? nextBatch - 1 : nextBatch;
        if (needed <= durableBatch) {
            action.run();
        } else {
            held.add(new Held(needed, action));
        }
    }

    /**
     * Writes the collected records unless a batch is still being written. Then they wait, together with everything
     * that arrives meanwhile, and share the next fsync.
     */
    public void startWriting() throws InterruptedException {
        boolean writing = nextBatch - 1 > durableBatch;
        if (!writing && !unwritten.isEmpty()) {
            Batch batch = new Batch(nextBatch, unwritten);
            nextBatch++;
            unwritten = new ArrayList<>();
            writer.write(batch);
        }
    }

    /** The batch with this number is on disk. Releases what waited for it, in the original order. */
    public void batchDurable(long batch) {
        durableBatch = batch;
        while (!held.isEmpty() && held.peek().batch() <= batch) {
            held.remove().action().run();
        }
    }

    /** Each batch is one fsync. */
    public long durableBatches() {
        return durableBatch;
    }
}
