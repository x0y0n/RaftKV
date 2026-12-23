package raftkv.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;
import raftkv.protocol.Reply;
import raftkv.protocol.RequestParser;
import raftkv.raft.LogEntry;
import raftkv.raft.LogRecord;

/**
 * The test plays the role of the log writer, so it decides exactly when a batch is on disk. Everything runs in
 * one thread: a reply is there immediately or never, so {@code getNow} is used instead of waiting.
 */
class ReplicaTest {

    private final List<Replica.Batch> written = new ArrayList<>();
    private long clock = 1_000;
    private Replica replica = replica();

    private Replica replica(LogEntry... recovered) {
        return new Replica(1, List.of(recovered), () -> clock, written::add);
    }

    private CompletableFuture<Reply> send(String line) throws Exception {
        CompletableFuture<Reply> reply = new CompletableFuture<>();
        replica.request(RequestParser.parse(line), reply);
        return reply;
    }

    private static LogRecord record(long index, long timestamp, String command) {
        return new LogRecord.Entry(new LogEntry(index, 0, timestamp, command));
    }

    @Test
    void noReplyBeforeTheEntryIsOnDisk() throws Exception {
        CompletableFuture<Reply> put = send("PUT a 1");
        assertEquals(List.of(new Replica.Batch(1, List.of(record(1, 1_000, "PUT \"a\" \"1\"")))), written);
        assertFalse(put.isDone());
        replica.batchDurable(1);
        assertEquals(new Reply.Ok(), put.getNow(null));
    }

    @Test
    void readsWaitForTheDiskToo() throws Exception {
        CompletableFuture<Reply> get = send("GET a");
        assertFalse(get.isDone());
        replica.batchDurable(1);
        assertEquals(new Reply.NotFound(), get.getNow(null));
    }

    @Test
    void requestsDuringAnFsyncShareTheNextBatch() throws Exception {
        CompletableFuture<Reply> first = send("PUT a 1");
        clock = 2_000;
        CompletableFuture<Reply> second = send("PUT a 2");
        CompletableFuture<Reply> third = send("GET a");
        assertEquals(1, written.size(), "only one batch may be written at a time");

        replica.batchDurable(1);
        assertTrue(first.isDone());
        assertFalse(second.isDone());
        assertEquals(
                new Replica.Batch(2, List.of(record(2, 2_000, "PUT \"a\" \"2\""), record(3, 2_000, "GET \"a\""))),
                written.get(1));

        replica.batchDurable(2);
        assertEquals(new Reply.Ok(), second.getNow(null));
        assertEquals(new Reply.Value("2"), third.getNow(null));
        assertEquals(2, written.size(), "nothing left to write");
    }

    @Test
    void statusWorksDuringAnFsyncAndShowsOnlyWhatIsDurable() throws Exception {
        send("PUT a 1");
        assertTrue(send("STATUS").getNow(null).format()
                .startsWith("STATUS id=1 keys=0 commands=0 applied_index=0 fsyncs=0 "));
        replica.batchDurable(1);
        assertTrue(send("STATUS").getNow(null).format()
                .startsWith("STATUS id=1 keys=1 commands=1 applied_index=1 fsyncs=1 "));
        assertEquals(1, written.size(), "STATUS must not be written to the log");
    }

    @Test
    void refusedRequestsAreNotWritten() throws Exception {
        assertTrue(send("PUT a 1 60").getNow(null).format().startsWith("ERR BAD_REQUEST "));
        assertEquals(List.of(), written);
    }

    @Test
    void aSlowDiskCannotFillTheMemory() throws Exception {
        List<CompletableFuture<Reply>> accepted = new ArrayList<>();
        for (int i = 0; i < 1_024; i++) {
            accepted.add(send("PUT a " + i));
        }
        assertTrue(send("PUT a refused").getNow(null).format().startsWith("ERR OVERLOADED "));

        replica.batchDurable(1);
        CompletableFuture<Reply> next = send("GET a");
        replica.batchDurable(2);
        replica.batchDurable(3);
        assertTrue(accepted.stream().allMatch(reply -> new Reply.Ok().equals(reply.getNow(null))));
        assertEquals(new Reply.Value("1023"), next.getNow(null));
    }

    @Test
    void recoveredEntriesAreAppliedAndNumberingContinues() throws Exception {
        replica = replica(new LogEntry(1, 0, 5, "PUT a 1"), new LogEntry(2, 0, 6, "PUT b 2"));
        CompletableFuture<Reply> get = send("GET a");
        assertEquals(new Replica.Batch(1, List.of(record(3, 1_000, "GET \"a\""))), written.get(0));
        replica.batchDurable(1);
        assertEquals(new Reply.Value("1"), get.getNow(null));
        assertTrue(send("STATUS").getNow(null).format()
                .startsWith("STATUS id=1 keys=2 commands=1 applied_index=3 fsyncs=1 "));
    }
}
