package raftkv.sim;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import raftkv.kv.KvStateMachine;
import raftkv.protocol.ErrorCode;
import raftkv.protocol.ProtocolException;
import raftkv.protocol.Reply;
import raftkv.protocol.Request;
import raftkv.protocol.RequestId;
import raftkv.protocol.RequestParser;
import raftkv.raft.LogEntry;

/**
 * A second implementation of the state machine that is as simple as possible: one list, searched from the start every
 * time. It exists only to check the results of the real one.
 */
final class ReferenceModel {

    private record Done(RequestId id, String command, Reply reply) {}

    private final int capacity;
    private long time;
    private final List<KvStateMachine.Entry> entries = new ArrayList<>(); // most recently used first
    private final List<Done> done = new ArrayList<>();

    ReferenceModel(int capacity) {
        this.capacity = capacity;
    }

    Reply apply(LogEntry entry) {
        if (entry.command().isEmpty()) {
            return null;
        }
        time = Math.max(time, entry.timestamp());
        entries.removeIf(item -> item.expiresAt() <= time);
        Request request = parse(entry.command());
        RequestId id = switch (request) {
            case Request.Put put -> put.id();
            case Request.Delete delete -> delete.id();
            default -> null;
        };
        if (id == null) {
            return execute(request);
        }
        for (Done earlier : done) {
            if (earlier.id().clientId().equals(id.clientId()) && earlier.id().seq() > id.seq()) {
                return new Reply.Error(ErrorCode.STALE_SEQUENCE, "");
            }
        }
        for (Done earlier : done) {
            if (earlier.id().equals(id)) {
                return earlier.command().equals(entry.command())
                        ? earlier.reply() : new Reply.Error(ErrorCode.SEQUENCE_REUSED, "");
            }
        }
        Reply reply = execute(request);
        done.add(new Done(id, entry.command(), reply));
        return reply;
    }

    private Reply execute(Request request) {
        return switch (request) {
            case Request.Put(RequestId id, String key, String value, long ttl) -> {
                remove(key);
                if (entries.size() == capacity) {
                    entries.removeLast();
                }
                entries.addFirst(new KvStateMachine.Entry(
                        key, value, ttl == Request.NO_TTL ? KvStateMachine.NEVER : time + ttl * 1_000));
                yield new Reply.Ok();
            }
            case Request.Get(String key) -> {
                KvStateMachine.Entry found = remove(key);
                if (found != null) {
                    entries.addFirst(found);
                }
                yield found == null ? new Reply.NotFound() : new Reply.Value(found.value());
            }
            case Request.Delete(RequestId id, String key) ->
                    remove(key) == null ? new Reply.NotFound() : new Reply.Deleted();
            case Request.Status() -> throw new IllegalStateException("STATUS in the log");
        };
    }

    private KvStateMachine.Entry remove(String key) {
        for (int i = 0; i < entries.size(); i++) {
            if (entries.get(i).key().equals(key)) {
                return entries.remove(i);
            }
        }
        return null;
    }

    /** Returns what is different, or null. */
    String difference(KvStateMachine.Snapshot actual) {
        Map<String, Long> lastNumbers = new HashMap<>();
        done.forEach(write -> lastNumbers.merge(write.id().clientId(), write.id().seq(), Math::max));
        Map<String, Long> actualNumbers = new HashMap<>();
        actual.sessions().forEach((client, session) -> actualNumbers.put(client, session.seq()));
        boolean same = time == actual.time() && entries.equals(actual.entries())
                && Objects.equals(lastNumbers, actualNumbers);
        return same ? null : "expected " + time + " " + entries + " " + lastNumbers + " but was " + actual;
    }

    private static Request parse(String line) {
        try {
            return RequestParser.parse(line);
        } catch (ProtocolException e) {
            throw new IllegalStateException(e);
        }
    }
}
