package raftkv.server;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.function.LongSupplier;
import raftkv.kv.KvStateMachine;
import raftkv.protocol.ErrorCode;
import raftkv.protocol.ProtocolException;
import raftkv.protocol.Reply;
import raftkv.protocol.Request;
import raftkv.protocol.RequestParser;
import raftkv.raft.LogEntry;
import raftkv.raft.LogRecord;
import raftkv.raft.RaftLog;

/**
 * The logic of one node without threads, files or sockets, so tests can control every step. Not
 * thread-safe: only the event loop uses it.
 *
 * <p>A command is appended to the log, written to disk, applied to the data and then answered, in this order.
 */
public final class Replica {

    /** Records that are written to disk together. Numbers start at 1 and are never reused. */
    public record Batch(long number, List<LogRecord> records) {}

    /** Starts writing a batch and returns immediately. {@link #batchDurable} reports the end. */
    public interface BatchWriter {
        void write(Batch batch) throws InterruptedException;
    }

    /** Limits the memory used when the disk is slower than the clients. */
    private static final int MAX_UNAPPLIED_ENTRIES = 1_024;

    /** Real terms start at 1, with the first election. */
    private static final long TERM_BEFORE_ANY_ELECTION = 0;

    private final int id;
    private final LongSupplier wallClock;
    private final BatchWriter writer;
    private final long startNanos = System.nanoTime();

    private final RaftLog log;
    private final KvStateMachine store = new KvStateMachine();
    private long lastApplied;
    private long commands;

    /** Clients that wait for the result of the entry with this index. */
    private final Map<Long, CompletableFuture<Reply>> waiting = new HashMap<>();

    private List<LogRecord> unwritten = new ArrayList<>();
    private long nextBatch = 1;
    private boolean writing;

    /** @param recovered the entries that were found on disk */
    public Replica(int id, List<LogEntry> recovered, LongSupplier wallClock, BatchWriter writer) {
        this.id = id;
        this.wallClock = wallClock;
        this.writer = writer;
        this.log = new RaftLog(recovered);
        applyDurableEntries();
    }

    /** Handles a request. The future is completed now or by a later call of {@link #batchDurable}. */
    public void request(Request request, CompletableFuture<Reply> reply) throws InterruptedException {
        if (request instanceof Request.Status) {
            reply.complete(status());
        } else if (needsMilestone5(request)) {
            reply.complete(new Reply.Error(
                    ErrorCode.BAD_REQUEST, "ttlSeconds and @clientId/seq are not supported yet"));
        } else if (log.lastIndex() - lastApplied >= MAX_UNAPPLIED_ENTRIES) {
            reply.complete(new Reply.Error(ErrorCode.OVERLOADED, "too many commands are waiting for the disk"));
        } else {
            LogEntry entry = new LogEntry(
                    log.lastIndex() + 1, TERM_BEFORE_ANY_ELECTION, wallClock.getAsLong(), request.format());
            log.append(entry, nextBatch);
            unwritten.add(new LogRecord.Entry(entry));
            waiting.put(entry.index(), reply);
            startWriting();
        }
    }

    /** The batch with this number is on disk. */
    public void batchDurable(long batch) throws InterruptedException {
        writing = false;
        log.batchDurable(batch);
        applyDurableEntries();
        startWriting();
    }

    /** Only one batch is written at a time. Records that arrive meanwhile share the next batch and its fsync. */
    private void startWriting() throws InterruptedException {
        if (!writing && !unwritten.isEmpty()) {
            writing = true;
            Batch batch = new Batch(nextBatch, unwritten);
            nextBatch++;
            unwritten = new ArrayList<>();
            writer.write(batch);
        }
    }

    private void applyDurableEntries() {
        while (lastApplied < log.durableIndex()) {
            lastApplied++;
            Reply reply = store.apply(parse(log.get(lastApplied)));
            CompletableFuture<Reply> client = waiting.remove(lastApplied);
            if (client != null) {
                commands++;
                client.complete(reply);
            }
        }
    }

    private static Request parse(LogEntry entry) {
        try {
            return RequestParser.parse(entry.command());
        } catch (ProtocolException e) {
            throw new IllegalStateException("invalid command in log entry " + entry.index(), e);
        }
    }

    /** Ignoring these options silently would break a promise to the client. */
    private static boolean needsMilestone5(Request request) {
        return switch (request) {
            case Request.Put put -> put.id() != null || put.ttlSeconds() != Request.NO_TTL;
            case Request.Delete delete -> delete.id() != null;
            default -> false;
        };
    }

    private Reply status() {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("id", id);
        fields.put("keys", store.size());
        fields.put("commands", commands);
        fields.put("applied_index", lastApplied);
        fields.put("fsyncs", nextBatch - (writing ? 2 : 1));
        fields.put("uptime_seconds", Duration.ofNanos(System.nanoTime() - startNanos).toSeconds());
        return new Reply.Status(fields);
    }
}
