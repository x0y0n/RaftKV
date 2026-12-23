package raftkv.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.OutputStream;
import java.io.PrintStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;
import raftkv.kv.KvStateMachine;
import raftkv.protocol.Reply;
import raftkv.protocol.RequestParser;
import raftkv.raft.LogEntry;
import raftkv.raft.LogRecord;
import raftkv.raft.Message;
import raftkv.raft.RaftNode;
import raftkv.storage.RecoveredLog;

/**
 * The test plays the role of the log writer, so it decides exactly when a batch is on disk. Everything runs in
 * one thread: a reply is there immediately or never, so {@code getNow} is used instead of waiting.
 */
class ReplicaTest {

    private final List<DurabilityGate.Batch> written = new ArrayList<>();
    private final List<String> sent = new ArrayList<>();
    private long wallClock = 1_000;
    private long now = 5_000;
    private Replica replica;

    private void create(List<Integer> cluster, LogEntry... recovered) {
        Replica.Environment environment = new Replica.Environment() {
            @Override
            public long monotonicMillis() {
                return now;
            }

            @Override
            public long wallClockMillis() {
                return wallClock;
            }

            @Override
            public void write(DurabilityGate.Batch batch) {
                written.add(batch);
            }

            @Override
            public void send(int to, Message message) {
                sent.add(to + " " + message);
            }
        };
        replica = new Replica(1, cluster, 3, new RecoveredLog(0, 0, List.of(recovered), 0), new Random(1), environment,
                new Log(1, new PrintStream(OutputStream.nullOutputStream())));
    }

    /** Batch 1 is the vote for itself, batch 2 is the empty entry of the new leader. */
    private void createSingleLeader(LogEntry... recovered) throws Exception {
        create(List.of(1), recovered);
        replica.tick();
        assertEquals(new DurabilityGate.Batch(1, List.of(new LogRecord.State(1, 1))), written.getLast());
        assertFalse(isLeader(), "its own vote must be on disk first");
        replica.batchDurable(1);
        assertTrue(isLeader());
        replica.batchDurable(2);
        written.clear();
    }

    private static Message heartbeat(long term, int from) {
        return new Message.AppendEntries(term, from, 0, 0, List.of(), 0);
    }

    private boolean isLeader() {
        return replica.raft().role() == RaftNode.Role.LEADER;
    }

    private CompletableFuture<Reply> send(String line) throws Exception {
        CompletableFuture<Reply> reply = new CompletableFuture<>();
        replica.request(RequestParser.parse(line), reply);
        return reply;
    }

    private String answer(String line) throws Exception {
        Reply reply = send(line).getNow(null);
        return reply == null ? "no reply yet" : reply.format();
    }

    private LogRecord record(long index, String command) {
        return new LogRecord.Entry(new LogEntry(index, 1, wallClock, command));
    }

    // --- one node

    @Test
    void noReplyBeforeTheEntryIsOnDisk() throws Exception {
        createSingleLeader();
        CompletableFuture<Reply> put = send("PUT a 1");
        assertEquals(List.of(new DurabilityGate.Batch(3, List.of(record(2, "PUT \"a\" \"1\"")))), written);
        assertFalse(put.isDone());
        replica.batchDurable(3);
        assertEquals(new Reply.Ok(), put.getNow(null));
    }

    @Test
    void readsWaitForTheDiskToo() throws Exception {
        createSingleLeader();
        CompletableFuture<Reply> get = send("GET a");
        assertFalse(get.isDone());
        replica.batchDurable(3);
        assertEquals(new Reply.NotFound(), get.getNow(null));
    }

    @Test
    void requestsDuringAnFsyncShareTheNextBatch() throws Exception {
        createSingleLeader();
        CompletableFuture<Reply> first = send("PUT a 1");
        wallClock = 2_000;
        CompletableFuture<Reply> second = send("PUT a 2");
        CompletableFuture<Reply> third = send("GET a");
        assertEquals(1, written.size(), "only one batch may be written at a time");

        replica.batchDurable(3);
        assertTrue(first.isDone());
        assertFalse(second.isDone());
        assertEquals(
                new DurabilityGate.Batch(4, List.of(record(3, "PUT \"a\" \"2\""), record(4, "GET \"a\""))),
                written.get(1));

        replica.batchDurable(4);
        assertEquals(new Reply.Ok(), second.getNow(null));
        assertEquals(new Reply.Value("2"), third.getNow(null));
        assertEquals(2, written.size(), "nothing left to write");
    }

    @Test
    void refusedRequestsAreNotWritten() throws Exception {
        createSingleLeader();
        create(List.of(1, 2, 3));
        assertTrue(answer("PUT a 1").startsWith("ERR NO_LEADER "));
        assertEquals(List.of(), written);
    }

    @Test
    void aSlowDiskCannotFillTheMemory() throws Exception {
        createSingleLeader();
        List<CompletableFuture<Reply>> accepted = new ArrayList<>();
        for (int i = 0; i < 1_024; i++) {
            accepted.add(send("PUT a " + i));
        }
        CompletableFuture<Reply> refused = send("PUT a refused");
        replica.batchDurable(3);
        CompletableFuture<Reply> next = send("GET a");
        replica.batchDurable(4);
        replica.batchDurable(5);
        assertTrue(refused.getNow(null).format().startsWith("ERR OVERLOADED "));
        assertTrue(accepted.stream().allMatch(reply -> new Reply.Ok().equals(reply.getNow(null))));
        assertEquals(new Reply.Value("1023"), next.getNow(null));
    }

    @Test
    void recoveredEntriesAreAppliedByTheNewLeader() throws Exception {
        create(List.of(1), new LogEntry(1, 0, 5, "PUT a 1"), new LogEntry(2, 0, 6, "PUT b 2"));
        assertTrue(answer("STATUS").contains(" keys=0 "), "it is not known yet that they are committed");
        createSingleLeader(new LogEntry(1, 0, 5, "PUT a 1"), new LogEntry(2, 0, 6, "PUT b 2"));
        assertTrue(answer("STATUS").contains(" keys=2 commands=0 "));
        CompletableFuture<Reply> get = send("GET a");
        replica.batchDurable(3);
        assertEquals(new Reply.Value("1"), get.getNow(null));
    }

    @Test
    void statusShowsTheNumbersOfTheNode() throws Exception {
        createSingleLeader();
        send("PUT a 1");
        replica.batchDurable(3);
        now += 7_000;
        assertEquals("STATUS id=1 role=LEADER term=1 leader=1 keys=1 commands=1 last_index=2 commit_index=2"
                + " applied_index=2 evictions=0 expirations=0 elections=1 fsyncs=3 uptime_seconds=7", answer("STATUS"));
    }

    /** The first attempt is not committed yet when the second arrives, so only the state machine can decide. */
    @Test
    void theSameWriteTwiceInTheLogIsExecutedOnce() throws Exception {
        createSingleLeader(new LogEntry(1, 0, 5, "PUT a 1"));
        CompletableFuture<Reply> first = send("@c/1 DELETE a");
        CompletableFuture<Reply> second = send("@c/1 DELETE a");
        CompletableFuture<Reply> other = send("@c/1 DELETE b");
        replica.batchDurable(3);
        replica.batchDurable(4);
        assertEquals(new Reply.Deleted(), first.getNow(null));
        assertEquals(new Reply.Deleted(), second.getNow(null), "the stored reply, not NOT_FOUND");
        assertTrue(other.getNow(null).format().startsWith("ERR SEQUENCE_REUSED "));
        assertEquals(5, replica.raft().log().lastIndex(), "all three are in the log");
    }

    @Test
    void theTimeInTheLogDecidesAboutTheTtl() throws Exception {
        createSingleLeader();
        send("PUT a 1 10");
        replica.batchDurable(3);
        wallClock += 10_000;
        CompletableFuture<Reply> get = send("GET a");
        replica.batchDurable(4);
        assertEquals(new Reply.NotFound(), get.getNow(null));
    }

    // --- three nodes

    @Test
    void aNodeWithoutLeaderSaysSoAndAFollowerRedirects() throws Exception {
        create(List.of(1, 2, 3));
        assertTrue(answer("PUT a 1").startsWith("ERR NO_LEADER "));
        replica.receive(heartbeat(1, 3));
        replica.batchDurable(1);
        assertEquals("REDIRECT 3", answer("PUT a 1"));
        assertTrue(answer("STATUS").startsWith("STATUS id=1 role=FOLLOWER term=1 leader=3 "));
    }

    /** Batch 1 is the vote for itself, batch 2 the empty entry. Node 2 confirms it, so entry 1 is committed. */
    private void createLeaderOfThree() throws Exception {
        create(List.of(1, 2, 3));
        now += 1_000;
        replica.tick();
        replica.batchDurable(1);
        replica.receive(new Message.VoteReply(1, 2, true));
        assertTrue(isLeader());
        replica.batchDurable(2);
        replica.receive(new Message.AppendAccepted(1, 2, 1));
        written.clear();
        sent.clear();
    }

    @Test
    void aWriteIsConfirmedOnlyWithAMajorityAndTheOwnDisk() throws Exception {
        createLeaderOfThree();
        CompletableFuture<Reply> put = send("PUT a 1");
        replica.batchDurable(3);
        assertFalse(put.isDone(), "only on one of three disks");
        replica.receive(new Message.AppendAccepted(1, 2, 2));
        assertEquals(new Reply.Ok(), put.getNow(null));

        CompletableFuture<Reply> second = send("PUT a 2");
        replica.receive(new Message.AppendAccepted(1, 2, 3));
        replica.receive(new Message.AppendAccepted(1, 3, 3));
        assertFalse(second.isDone(), "committed by the others, but not on the own disk yet");
        replica.batchDurable(4);
        assertEquals(new Reply.Ok(), second.getNow(null));
    }

    @Test
    void aReadIsNotAnsweredWithoutAMajority() throws Exception {
        createLeaderOfThree();
        CompletableFuture<Reply> get = send("GET a");
        replica.batchDurable(3);
        assertFalse(get.isDone(), "another leader may already have newer data");
        replica.receive(new Message.AppendAccepted(1, 3, 2));
        assertEquals(new Reply.NotFound(), get.getNow(null));
    }

    @Test
    void waitingClientsLearnThatTheOutcomeIsUnknownWhenLeadershipIsLost() throws Exception {
        createLeaderOfThree();
        CompletableFuture<Reply> put = send("PUT a 1");
        replica.receive(heartbeat(2, 3));
        replica.batchDurable(3);
        replica.batchDurable(4);
        assertTrue(put.getNow(null).format().startsWith("ERR UNKNOWN_OUTCOME "));
    }

    @Test
    void aFollowerAppliesWhatTheLeaderCommitted() throws Exception {
        create(List.of(1, 2, 3));
        LogEntry put = new LogEntry(1, 1, 5, "PUT a 1");
        replica.receive(new Message.AppendEntries(1, 2, 0, 0, List.of(put), 1));
        assertEquals(0, replica.lastApplied(), "committed, but not on the own disk yet");
        replica.batchDurable(1);
        assertEquals(1, replica.lastApplied());
        assertEquals(List.of(new KvStateMachine.Entry("a", "1", KvStateMachine.NEVER)),
                replica.store().snapshot().entries());
    }

    /**
     * Entry 1 of term 2 is being written. Term 3 replaces it, then the leader of term 4 brings back the entry of
     * term 2. The report of the first write may release only the answer to the first message.
     */
    @Test
    void aLateReportDoesNotConfirmTheSameEntryWrittenAgain() throws Exception {
        create(List.of(1, 2, 3));
        LogEntry old = new LogEntry(1, 2, 0, "PUT a 2");
        LogEntry other = new LogEntry(1, 3, 0, "PUT a 3");
        replica.receive(new Message.AppendEntries(2, 2, 0, 0, List.of(old), 0));
        replica.receive(new Message.AppendEntries(3, 3, 0, 0, List.of(other), 0));
        replica.receive(new Message.AppendEntries(4, 2, 0, 0, List.of(old), 1));

        replica.batchDurable(1);
        assertEquals(List.of("2 " + new Message.AppendAccepted(2, 1, 1)), sent);
        assertEquals(0, replica.raft().log().durableIndex());
        assertEquals(0, replica.lastApplied());

        replica.batchDurable(2);
        assertEquals("2 " + new Message.AppendAccepted(4, 1, 1), sent.getLast());
        assertEquals(1, replica.raft().log().durableIndex());
        assertEquals(1, replica.lastApplied());
    }

    @Test
    void aVoteWaitsForTheDisk() throws Exception {
        create(List.of(1, 2, 3));
        replica.receive(new Message.RequestVote(5, 2, 0, 0));
        assertEquals(List.of(), sent);
        replica.batchDurable(1);
        assertEquals(List.of("2 " + new Message.VoteReply(5, 1, true)), sent);
    }

    @Test
    void aRefusalThatRevealsANewTermWaitsForTheDisk() throws Exception {
        create(List.of(1, 2, 3), new LogEntry(1, 0, 0, "GET a"));
        replica.receive(new Message.RequestVote(5, 2, 0, 0)); // outdated log, so no vote
        assertEquals(List.of(), sent);
        replica.batchDurable(1);
        assertEquals(List.of("2 " + new Message.VoteReply(5, 1, false)), sent);
    }

    @Test
    void anAnswerToAnOldLeaderWaitsUntilTheNewTermIsOnDisk() throws Exception {
        create(List.of(1, 2, 3));
        replica.receive(heartbeat(5, 2));
        replica.receive(heartbeat(4, 3));
        assertEquals(List.of(), sent);
        replica.batchDurable(1);
        assertEquals(List.of("2 " + new Message.AppendAccepted(5, 1, 0), "3 " + new Message.AppendRejected(5, 1, 0, 0)), sent);
    }

    @Test
    void statusRevealsATermOnlyWhenItIsOnDisk() throws Exception {
        create(List.of(1, 2, 3));
        replica.receive(new Message.RequestVote(5, 2, 0, 0));
        CompletableFuture<Reply> first = send("STATUS");
        replica.receive(new Message.RequestVote(6, 3, 0, 0));
        CompletableFuture<Reply> second = send("STATUS");
        assertFalse(first.isDone());

        replica.batchDurable(1);
        assertTrue(first.getNow(null).format().contains(" term=5 "), "term 6 is not on disk yet");
        assertFalse(second.isDone());
        replica.batchDurable(2);
        assertTrue(second.getNow(null).format().contains(" term=6 "));
    }

    @Test
    void heartbeatsDoNotWaitForASlowDisk() throws Exception {
        create(List.of(1, 2, 3));
        now += 1_000;
        replica.tick();
        assertEquals(List.of(), sent, "requests for votes wait for the own vote");
        replica.batchDurable(1);
        replica.receive(new Message.VoteReply(1, 2, true));
        sent.clear();
        now += 100;
        replica.tick(); // the empty entry of the new leader is still being written
        Message expected = new Message.AppendEntries(
                1, 1, 0, 0, List.of(new LogEntry(1, 1, 0, RaftNode.NO_OP)), 0);
        assertEquals(List.of("2 " + expected, "3 " + expected), sent);
    }
}
