package raftkv.raft;

import java.util.ArrayList;
import java.util.List;

/** The log in memory. It knows which entries are already on the local disk. Indexes start at 1. */
public final class RaftLog {

    /** An entry and the number of the write batch that brings it to disk. */
    private record Slot(LogEntry entry, long batch) {}

    private static final long ALREADY_ON_DISK = 0;

    private final List<Slot> slots = new ArrayList<>();
    private long durableIndex;

    /** Starts with entries that were read from disk. */
    public RaftLog(List<LogEntry> recovered) {
        for (LogEntry entry : recovered) {
            append(entry, ALREADY_ON_DISK);
        }
        durableIndex = lastIndex();
    }

    /** Adds an entry that will be written with the given batch. Batch numbers start at 1 and never decrease. */
    public void append(LogEntry entry, long batch) {
        if (entry.index() != lastIndex() + 1) {
            throw new IllegalArgumentException("expected index " + (lastIndex() + 1) + ", got " + entry.index());
        }
        slots.add(new Slot(entry, batch));
    }

    /** Batch {@code batch} is on disk, so all entries up to this batch are durable. */
    public void batchDurable(long batch) {
        while (durableIndex < lastIndex() && slot(durableIndex + 1).batch() <= batch) {
            durableIndex++;
        }
    }

    public LogEntry get(long index) {
        return slot(index).entry();
    }

    public long lastIndex() {
        return slots.size();
    }

    /** The term of the last entry, 0 if the log is empty. */
    public long lastTerm() {
        return slots.isEmpty() ? 0 : slots.getLast().entry().term();
    }

    /** The last entry that is certainly on the local disk. */
    public long durableIndex() {
        return durableIndex;
    }

    private Slot slot(long index) {
        return slots.get(Math.toIntExact(index - 1));
    }
}
