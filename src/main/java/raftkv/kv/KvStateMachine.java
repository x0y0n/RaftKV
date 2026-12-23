package raftkv.kv;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import raftkv.protocol.Reply;
import raftkv.protocol.Request;

/** The data of one node. Not thread-safe: only the event loop uses it. */
public final class KvStateMachine {

    // shortcut: no size limit, until LruCache replaces this map in milestone 5
    private final Map<String, String> entries = new HashMap<>();

    /** Executes a request that reads or changes data. */
    public Reply apply(Request request) {
        return switch (request) {
            case Request.Put put -> {
                entries.put(put.key(), put.value());
                yield new Reply.Ok();
            }
            case Request.Get get -> {
                String value = entries.get(get.key());
                yield value == null ? new Reply.NotFound() : new Reply.Value(value);
            }
            case Request.Delete delete ->
                    entries.remove(delete.key()) == null ? new Reply.NotFound() : new Reply.Deleted();
            case Request.Status status -> throw new IllegalArgumentException("STATUS does not touch the data");
        };
    }

    /** A read-only view, used to compare nodes. */
    public Map<String, String> contents() {
        return Collections.unmodifiableMap(entries);
    }

    public int size() {
        return entries.size();
    }
}
