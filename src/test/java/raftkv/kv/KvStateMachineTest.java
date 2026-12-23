package raftkv.kv;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;
import raftkv.protocol.Reply;
import raftkv.protocol.Request;

class KvStateMachineTest {

    private final KvStateMachine store = new KvStateMachine();

    private Reply put(String key, String value) {
        return store.apply(new Request.Put(null, key, value, Request.NO_TTL));
    }

    private Reply get(String key) {
        return store.apply(new Request.Get(key));
    }

    private Reply delete(String key) {
        return store.apply(new Request.Delete(null, key));
    }

    @Test
    void getReturnsWhatWasPut() {
        assertEquals(new Reply.Ok(), put("a", "1"));
        assertEquals(new Reply.Value("1"), get("a"));
    }

    @Test
    void putReplacesTheOldValue() {
        put("a", "1");
        put("a", "2");
        assertEquals(new Reply.Value("2"), get("a"));
        assertEquals(1, store.size());
    }

    @Test
    void missingKeyIsNotFound() {
        assertEquals(new Reply.NotFound(), get("a"));
        assertEquals(new Reply.NotFound(), delete("a"));
    }

    @Test
    void deleteRemovesTheKey() {
        put("a", "1");
        assertEquals(new Reply.Deleted(), delete("a"));
        assertEquals(new Reply.NotFound(), get("a"));
        assertEquals(0, store.size());
    }
}
