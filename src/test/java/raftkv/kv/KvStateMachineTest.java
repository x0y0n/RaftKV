package raftkv.kv;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;
import raftkv.protocol.ErrorCode;
import raftkv.protocol.Reply;

class KvStateMachineTest {

    private static final Reply OK = new Reply.Ok();
    private static final Reply DELETED = new Reply.Deleted();
    private static final Reply NOT_FOUND = new Reply.NotFound();

    private KvStateMachine store = new KvStateMachine(3);
    /** Timestamp of the next entries in milliseconds. */
    private long clock = 1_000;

    private Reply run(String command) {
        return store.apply(command, clock);
    }

    private static Reply value(String text) {
        return new Reply.Value(text);
    }

    /** Most recently used first. */
    private List<String> keys() {
        return store.snapshot().entries().stream().map(KvStateMachine.Entry::key).toList();
    }

    private void assertError(ErrorCode code, Reply reply) {
        assertTrue(reply instanceof Reply.Error error && error.code() == code, reply.format());
    }

    // --- basics

    @Test
    void putGetAndDelete() {
        assertEquals(NOT_FOUND, run("GET a"));
        assertEquals(NOT_FOUND, run("DELETE a"));
        assertEquals(OK, run("PUT a 1"));
        assertEquals(OK, run("PUT a 2"));
        assertEquals(value("2"), run("GET a"));
        assertEquals(1, store.size());
        assertEquals(DELETED, run("DELETE a"));
        assertEquals(NOT_FOUND, run("GET a"));
        assertEquals(0, store.size());
    }

    // --- TTL

    @Test
    void aKeyExpiresExactlyAfterItsTtl() {
        run("PUT a 1 10");
        clock = 10_999;
        assertEquals(value("1"), run("GET a"));
        clock = 11_000;
        assertEquals(NOT_FOUND, run("GET a"));
        assertEquals(0, store.size());
        assertEquals(1, store.expirations());
    }

    @Test
    void anExpiredKeyCannotBeDeleted() {
        run("PUT a 1 10");
        clock = 11_000;
        assertEquals(NOT_FOUND, run("DELETE a"));
    }

    @Test
    void aNewPutReplacesTheOldTtl() {
        run("PUT a 1 10");
        run("PUT b 1 10");
        run("PUT a 2");
        run("PUT b 2 20");
        clock = 20_999;
        assertEquals(value("2"), run("GET a"));
        assertEquals(value("2"), run("GET b"));
        clock = 21_000;
        assertEquals(value("2"), run("GET a"));
        assertEquals(NOT_FOUND, run("GET b"));
    }

    @Test
    void theTtlOfADeletedOrEvictedKeyIsForgotten() {
        run("PUT a 1 10");
        run("DELETE a");
        run("PUT a 2");
        run("PUT b 1 10");
        run("PUT c 1");
        run("GET a");
        run("PUT d 1"); // evicts b
        run("PUT b 2"); // evicts c
        clock = 11_000;
        assertEquals(value("2"), run("GET a"));
        assertEquals(value("2"), run("GET b"));
        assertEquals(0, store.expirations());
    }

    /** A new leader may have a slower clock. */
    @Test
    void timeNeverMovesBack() {
        run("PUT a 1 10"); // until 11,000
        clock = 11_000;
        assertEquals(NOT_FOUND, run("GET a"));
        clock = 5_000;
        assertEquals(NOT_FOUND, run("GET a"));
        run("PUT b 1 10"); // counts from 11,000, not from 5,000
        clock = 20_999;
        assertEquals(value("1"), run("GET b"));
        clock = 21_000;
        assertEquals(NOT_FOUND, run("GET b"));
    }

    /** The documented limit: the time of the leader decides, right or wrong. */
    @Test
    void aWrongClockOfTheLeaderExpiresKeysTooEarlyAndThenTooLate() {
        run("PUT early 1 60");
        clock = 1_000_000; // this leader is far ahead
        assertEquals(NOT_FOUND, run("GET early"));
        run("PUT late 1 10");
        clock = 31_000; // the next leader is right again, 30 seconds after the start
        assertEquals(value("1"), run("GET late"), "time stands still until the clocks catch up");
        clock = 1_009_999;
        assertEquals(value("1"), run("GET late"));
        clock = 1_010_000;
        assertEquals(NOT_FOUND, run("GET late"));
    }

    // --- LRU

    @Test
    void theLeastRecentlyUsedKeyIsEvicted() {
        run("PUT a 1");
        run("PUT b 1");
        run("PUT c 1");
        run("GET a");
        run("PUT d 1");
        assertEquals(List.of("d", "a", "c"), keys());
        assertEquals(NOT_FOUND, run("GET b"), "acknowledged, but evicted on purpose");
        assertEquals(1, store.evictions());
    }

    @Test
    void anExpiredKeyNeverCostsALiveKeyItsPlace() {
        run("PUT old 1");
        run("PUT x 1 10");
        run("PUT y 1 10"); // full, and "old" is the least recently used key
        clock = 11_000;
        run("PUT new 1");
        assertEquals(List.of("new", "old"), keys());
        assertEquals(0, store.evictions());
        assertEquals(2, store.expirations());
    }

    // --- sessions

    @Test
    void aRepeatedWriteReturnsTheOriginalReplyAndIsNotExecutedAgain() {
        run("PUT a 1");
        assertEquals(DELETED, run("@c/1 DELETE a"));
        run("PUT a 2");
        assertEquals(DELETED, run("@c/1 DELETE a"));
        assertEquals(value("2"), run("GET a"));
    }

    @Test
    void aRepeatedWriteDoesNotEvenChangeTheEvictionOrderOrTheTtl() {
        run("@c/1 PUT a 1 10");
        run("PUT b 1");
        var before = store.snapshot();
        assertEquals(OK, run("@c/1 PUT a 1 10"));
        assertEquals(before, store.snapshot());
    }

    @Test
    void theStoredReplySurvivesEvictionAndExpiry() {
        run("@c/1 PUT a 1 10");
        run("@d/1 PUT b 1");
        clock = 11_000;
        for (String key : List.of("x", "y", "z")) {
            run("PUT " + key + " 1");
        }
        assertEquals(OK, run("@c/1 PUT a 1 10"));
        assertEquals(OK, run("@d/1 PUT b 1"));
        assertEquals(List.of("z", "y", "x"), keys(), "nothing came back");
    }

    @Test
    void anOlderNumberIsRefusedAndChangesNothing() {
        run("@c/1 PUT a 1");
        run("@c/5 PUT a 5"); // numbers may be skipped
        var before = store.snapshot();
        assertError(ErrorCode.STALE_SEQUENCE, run("@c/1 PUT a 1"));
        assertError(ErrorCode.STALE_SEQUENCE, run("@c/4 PUT a 4"));
        assertEquals(before, store.snapshot());
    }

    @Test
    void theSameNumberWithADifferentCommandIsRefusedAndChangesNothing() {
        run("@c/1 PUT a 1");
        var before = store.snapshot();
        for (String other : List.of("PUT a 2", "PUT b 1", "PUT a 1 10", "DELETE a")) {
            assertError(ErrorCode.SEQUENCE_REUSED, run("@c/1 " + other));
        }
        assertEquals(before, store.snapshot());
        assertEquals(OK, run("@c/1 PUT a 1"), "the original is still remembered");
    }

    @Test
    void clientsDoNotShareNumbers() {
        assertEquals(OK, run("@c/7 PUT a 1"));
        assertEquals(OK, run("@d/1 PUT a 2"));
        assertEquals(value("2"), run("GET a"));
    }

    @Test
    void sessionsAreNotLimitedByTheCapacity() {
        for (int i = 0; i < 100; i++) {
            run("@client" + i + "/1 PUT key" + i + " 1");
        }
        assertEquals(3, store.size());
        assertEquals(100, store.snapshot().sessions().size());
        assertEquals(OK, run("@client0/1 PUT key0 1"));
        assertEquals(List.of("key99", "key98", "key97"), keys());
    }

    // --- everything together

    @Test
    void theSameEntriesAlwaysGiveTheSameState() {
        List<String> commands = List.of("@c/1 PUT a 1 5", "PUT b 1", "GET a", "PUT c 1 3", "@c/1 PUT a 1 5", "PUT d 1",
                "@c/2 DELETE b", "PUT e 1", "GET c");
        for (String command : commands) {
            run(command);
            clock += 1_000;
        }
        var first = store.snapshot();
        store = new KvStateMachine(3);
        clock = 1_000;
        for (String command : commands) {
            run(command);
            clock += 1_000;
        }
        assertEquals(first, store.snapshot());
    }
}
