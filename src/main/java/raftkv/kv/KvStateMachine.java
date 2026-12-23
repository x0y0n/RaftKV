package raftkv.kv;

import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import raftkv.protocol.ErrorCode;
import raftkv.protocol.ProtocolException;
import raftkv.protocol.Reply;
import raftkv.protocol.Request;
import raftkv.protocol.RequestId;
import raftkv.protocol.RequestParser;

/**
 * The data of one node. Its state depends only on the applied commands and their timestamps, never on the clock of
 * this node, so all nodes evict and expire the same keys. Not thread-safe: only the event loop uses it.
 */
public final class KvStateMachine {

    /** {@link Entry#expiresAt} of a key without TTL. */
    public static final long NEVER = Long.MAX_VALUE;

    public record Entry(String key, String value, long expiresAt) {}

    /** The last write of a client. The command text is shared with the log, so it needs no extra memory. */
    public record Session(long seq, String command, Reply reply) {}

    /** The complete state, to compare nodes. The most recently used entry is first. */
    public record Snapshot(long time, List<Entry> entries, Map<String, Session> sessions) {}

    private final LruCache<String, Entry> entries;
    /** The entries with a TTL. The one that expires next is first. */
    private final TreeSet<Entry> expiring =
            new TreeSet<>(Comparator.comparingLong(Entry::expiresAt).thenComparing(Entry::key));
    /** The last write of each client. Not limited by the capacity and never evicted. */
    private final Map<String, Session> sessions = new HashMap<>();
    private long time;
    private long evictions;
    private long expirations;

    /** @param maxEntries must be the same on all nodes, otherwise they evict different keys */
    public KvStateMachine(int maxEntries) {
        entries = new LruCache<>(maxEntries);
    }

    /**
     * Executes a command that reads or changes data. A repeated write is recognised here and not when it arrives,
     * because the first attempt may already be in the log without being executed.
     *
     * @param command in the form of {@link Request#format}
     * @param timestamp time of day of the leader that created the log entry
     */
    public Reply apply(String command, long timestamp) {
        time = Math.max(time, timestamp); // the clock of a new leader may be behind
        removeExpired();
        Request request = parse(command);
        RequestId id = request.id();
        if (id == null) {
            return execute(request);
        }
        Session last = sessions.get(id.clientId());
        if (last != null && id.seq() < last.seq()) {
            return new Reply.Error(ErrorCode.STALE_SEQUENCE, "the last number of this client is " + last.seq());
        }
        if (last != null && id.seq() == last.seq()) {
            return command.equals(last.command()) ? last.reply() : new Reply.Error(
                    ErrorCode.SEQUENCE_REUSED, "this client used the number for a different command");
        }
        Reply reply = execute(request);
        sessions.put(id.clientId(), new Session(id.seq(), command, reply));
        return reply;
    }

    private Reply execute(Request request) {
        return switch (request) {
            case Request.Put put -> {
                put(put);
                yield new Reply.Ok();
            }
            case Request.Get get -> {
                Entry entry = entries.get(get.key());
                yield entry == null ? new Reply.NotFound() : new Reply.Value(entry.value());
            }
            case Request.Delete delete -> {
                Entry removed = entries.remove(delete.key());
                forgetExpiry(removed);
                yield removed == null ? new Reply.NotFound() : new Reply.Deleted();
            }
            case Request.Status status -> throw new IllegalArgumentException("STATUS does not touch the data");
        };
    }

    private void put(Request.Put put) {
        long expiresAt = put.ttlSeconds() == Request.NO_TTL ? NEVER : time + put.ttlSeconds() * 1_000;
        Entry entry = new Entry(put.key(), put.value(), expiresAt);
        forgetExpiry(entries.get(put.key())); // the old TTL of this key no longer counts
        Entry evicted = entries.put(put.key(), entry);
        if (evicted != null) {
            forgetExpiry(evicted);
            evictions++;
        }
        if (expiresAt != NEVER) {
            expiring.add(entry);
        }
    }

    private void forgetExpiry(Entry entry) {
        if (entry != null) {
            expiring.remove(entry);
        }
    }

    /** Runs before every command, so an expired key can neither be read nor cost a live key its place. */
    private void removeExpired() {
        while (!expiring.isEmpty() && expiring.first().expiresAt() <= time) {
            entries.remove(expiring.pollFirst().key());
            expirations++;
        }
    }

    private static Request parse(String command) {
        try {
            return RequestParser.parse(command);
        } catch (ProtocolException e) {
            throw new IllegalStateException("invalid command in the log", e);
        }
    }

    public Snapshot snapshot() {
        return new Snapshot(time, entries.valuesByRecency(), Map.copyOf(sessions));
    }

    /** Includes keys that expired after the last command. */
    public int size() {
        return entries.size();
    }

    public long evictions() {
        return evictions;
    }

    public long expirations() {
        return expirations;
    }
}
