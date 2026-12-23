package raftkv.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import raftkv.kv.KvStateMachine;
import raftkv.protocol.Reply;
import raftkv.raft.LogEntry;
import raftkv.raft.LogRecord;
import raftkv.raft.Message;

/** The replication cases that every Raft implementation must get right, one by one. */
class ReplicationTest {

    static LongStream seeds() {
        return Seeds.all();
    }

    private static Simulation.Machine awaitLeader(Simulation simulation) {
        assertTrue(simulation.runUntil(() -> simulation.agreedLeader() != null, 20_000), "no leader");
        return simulation.agreedLeader();
    }

    private static Reply execute(Simulation simulation, Simulation.Machine leader, String line) {
        CompletableFuture<Reply> reply = simulation.request(leader.id, line);
        assertTrue(simulation.runUntil(reply::isDone, 5_000), "no reply to " + line);
        return reply.getNow(null);
    }

    // --- Figure 8 of the Raft paper

    private static LogEntry entry(long index, long term) {
        return new LogEntry(index, term, 0, "PUT k t" + term);
    }

    private static void prepare(Simulation simulation, int id, LogEntry... entries) throws Exception {
        List<LogRecord> records = new java.util.ArrayList<>(List.of(new LogRecord.State(3, 0)));
        for (LogEntry entry : entries) {
            records.add(new LogRecord.Entry(entry));
        }
        simulation.prepareDisk(id, records);
    }

    /**
     * Starts at step (c) of the figure: entry 2 exists with term 2 on nodes 1 and 2, and with term 3 on node 5, which is
     * down. Node 1 becomes leader and copies its entry 2 to node 3, so it is on a majority. Node 1 must not count it as
     * committed, because in step (d) it fails and node 5 replaces the entry everywhere.
     */
    @Test
    void figure8() throws Exception {
        Simulation simulation = new Simulation(8, 5);
        prepare(simulation, 1, entry(1, 1), entry(2, 2));
        prepare(simulation, 2, entry(1, 1), entry(2, 2));
        prepare(simulation, 3, entry(1, 1));
        prepare(simulation, 4, entry(1, 1));
        prepare(simulation, 5, entry(1, 1), entry(2, 3));

        // Node 1 wins the election of term 4, but its own entries do not get through yet.
        simulation.filter = (from, to, message) -> !(message instanceof Message.AppendEntries);
        simulation.start(1, ElectionTest.fixedFirstTimeout(0, 1));
        for (int id : List.of(2, 3, 4)) {
            simulation.start(id, ElectionTest.fixedFirstTimeout(400, id));
        }
        Simulation.Machine one = simulation.machines.get(1);
        assertTrue(simulation.runUntil(one::isLeader, 700));
        assertEquals(4, one.raft().term());

        // Node 3 gets entry 2, but not yet the entry of term 4. Its answer goes to node 1.
        simulation.deliver(3, new Message.AppendEntries(4, 1, 1, 1, List.of(entry(2, 2)), 0));
        simulation.deliver(2, new Message.AppendEntries(4, 1, 2, 2, List.of(), 0));
        simulation.runFor(100);
        assertTrue(simulation.sent.contains(new Simulation.Sent(1, new Message.AppendAccepted(4, 3, 2))));
        assertTrue(simulation.sent.contains(new Simulation.Sent(1, new Message.AppendAccepted(4, 2, 2))));
        assertEquals(entry(2, 2), simulation.machines.get(3).raft().log().get(2));
        assertEquals(0, one.raft().commitIndex(), "entry 2 is on nodes 1, 2 and 3, but it is from term 2");

        // Step (d): node 1 fails. Node 5 can win, because its last term 3 is newer than 2.
        simulation.crash(1, Simulation.Crash.POWER_LOSS);
        simulation.filter = (from, to, message) -> !(message instanceof Message.RequestVote) || from == 5;
        simulation.start(5, ElectionTest.fixedFirstTimeout(0, 5));
        Simulation.Machine five = simulation.machines.get(5);
        assertTrue(simulation.runUntil(five::isLeader, 20_000));
        simulation.filter = (from, to, message) -> true;
        simulation.start(1);
        assertTrue(simulation.runUntil(simulation::converged, 20_000));
        for (Simulation.Machine machine : simulation.machines.values()) {
            assertEquals(entry(2, 3), machine.raft().log().get(2), "node " + machine.id);
            assertEquals(List.of(new KvStateMachine.Entry("k", "t3", KvStateMachine.NEVER)),
                    machine.replica.store().snapshot().entries());
        }
        assertEquals(List.of(), simulation.violations);
    }

    // --- a follower that is far behind

    @Test
    void aFollowerThatIsFarBehindCatchesUpWithFewMessages() {
        Simulation simulation = new Simulation(1, 3);
        simulation.startAll();
        Simulation.Machine leader = awaitLeader(simulation);
        int behind = leader.id == 1 ? 2 : 1;
        assertEquals(new Reply.Ok(), execute(simulation, leader, "PUT before 1"));
        simulation.crash(behind, Simulation.Crash.POWER_LOSS);
        for (int i = 0; i < 5_000; i += 500) {
            for (int j = i; j < i + 500; j++) {
                simulation.request(leader.id, "PUT key" + j % 100 + " " + j);
            }
            simulation.runFor(200);
        }
        assertTrue(leader.raft().commitIndex() > 5_000);

        simulation.sent.clear();
        simulation.start(behind);
        Simulation.Machine follower = simulation.machines.get(behind);
        assertTrue(simulation.runUntil(() -> follower.replica.lastApplied() == leader.replica.lastApplied(), 3_000));
        assertEquals(leader.replica.store().snapshot(), follower.replica.store().snapshot());
        long messages = simulation.sent.stream()
                .filter(sent -> sent.to() == behind && sent.message() instanceof Message.AppendEntries)
                .count();
        assertTrue(messages < 50, "messages: " + messages);
        assertEquals(List.of(), simulation.violations);
    }

    // --- no stale reads

    @ParameterizedTest(name = "seed {0}")
    @MethodSource("seeds")
    void anOldLeaderInAPartitionDoesNotAnswerWithStaleData(long seed) {
        Simulation simulation = new Simulation(seed, 3);
        simulation.startAll();
        Simulation.Machine old = awaitLeader(simulation);
        assertEquals(new Reply.Ok(), execute(simulation, old, "PUT a old"));

        simulation.isolate(old.id);
        assertTrue(simulation.runUntil(() -> simulation.machines.values().stream()
                .anyMatch(machine -> machine != old && machine.isLeader()), 20_000));
        Simulation.Machine current = simulation.machines.values().stream()
                .filter(machine -> machine != old && machine.isLeader()).findFirst().orElseThrow();
        assertEquals(new Reply.Ok(), execute(simulation, current, "PUT a new"));

        assertTrue(old.isLeader(), "it still believes that it is the leader");
        CompletableFuture<Reply> stale = simulation.request(old.id, "GET a");
        simulation.runFor(5_000);
        assertNull(stale.getNow(null), "it cannot reach a majority, so it must not answer");

        simulation.healNetwork();
        assertTrue(simulation.runUntil(simulation::converged, 20_000));
        assertTrue(stale.getNow(null).format().startsWith("ERR UNKNOWN_OUTCOME "), "" + stale.getNow(null));
        assertEquals(new Reply.Value("new"), execute(simulation, simulation.agreedLeader(), "GET a"));
        assertEquals(List.of(), simulation.violations);
    }

    // --- retries, eviction and expiry across leaders and restarts

    /** The write is committed, but the client does not get the reply and asks the next leader. */
    @Test
    void aRetryAtANewLeaderReturnsTheOriginalReply() {
        Simulation simulation = new Simulation(1, 3);
        simulation.startAll();
        Simulation.Machine first = awaitLeader(simulation);
        execute(simulation, first, "PUT a 1");
        assertEquals(new Reply.Deleted(), execute(simulation, first, "@c/1 DELETE a"));
        simulation.runFor(200); // the followers also learn that it is committed
        simulation.crash(first.id, Simulation.Crash.POWER_LOSS);

        Simulation.Machine second = awaitNewLeader(simulation, first);
        assertEquals(new Reply.Ok(), execute(simulation, second, "PUT a 2"));
        assertEquals(new Reply.Deleted(), execute(simulation, second, "@c/1 DELETE a"));
        assertEquals(new Reply.Value("2"), execute(simulation, second, "GET a"));
        assertEquals(List.of(), simulation.violations);
    }

    @Test
    void theWholeStateIsTheSameAfterARestartOfAllNodes() {
        Simulation simulation = new Simulation(1, 3);
        simulation.maxEntries = 3;
        simulation.startAll();
        Simulation.Machine leader = awaitLeader(simulation);
        for (String command : List.of("@c/1 PUT a 1", "PUT b 1 60", "PUT c 1 1", "GET a", "GET b",
                "@d/9 PUT d 1", "GET b")) {
            execute(simulation, leader, command);
        }
        simulation.runFor(200);
        KvStateMachine.Snapshot before = leader.replica.store().snapshot();
        assertEquals(List.of("b", "d", "a"),
                before.entries().stream().map(KvStateMachine.Entry::key).toList(), "c was evicted");
        assertEquals(Set.of("c", "d"), before.sessions().keySet());

        for (int id = 1; id <= 3; id++) {
            simulation.crash(id, Simulation.Crash.POWER_LOSS);
        }
        simulation.startAll();
        assertTrue(simulation.runUntil(simulation::converged, 20_000));
        for (Simulation.Machine machine : simulation.machines.values()) {
            assertEquals(before, machine.replica.store().snapshot(), "node " + machine.id);
        }
        assertEquals(List.of(), simulation.violations);
    }

    /** The second leader is 40 seconds behind the first. A key must not come back or live longer than its TTL. */
    @Test
    void theClockOfASlowLeaderDoesNotMoveTimeBack() {
        Simulation simulation = new Simulation(1, 3);
        simulation.startAll();
        Simulation.Machine first = awaitLeader(simulation);
        simulation.machines.values().stream().filter(machine -> machine != first)
                .forEach(machine -> machine.clockError = -40_000);
        execute(simulation, first, "PUT a 1 1");
        simulation.runFor(1_000);
        assertEquals(new Reply.NotFound(), execute(simulation, first, "GET a"));
        long time = first.replica.store().snapshot().time();
        simulation.crash(first.id, Simulation.Crash.PROCESS_KILL);

        Simulation.Machine second = awaitNewLeader(simulation, first);
        assertEquals(new Reply.NotFound(), execute(simulation, second, "GET a"));
        assertEquals(time, second.replica.store().snapshot().time());
        assertEquals(List.of(), simulation.violations);
    }

    private static Simulation.Machine awaitNewLeader(Simulation simulation, Simulation.Machine old) {
        assertTrue(simulation.runUntil(() -> simulation.machines.values().stream()
                .anyMatch(machine -> machine != old && machine.isLeader()), 20_000));
        return simulation.machines.values().stream()
                .filter(machine -> machine != old && machine.isLeader()).findFirst().orElseThrow();
    }

    // --- slow disks

    /** An fsync of 5 seconds is five times the longest election timeout. */
    @Test
    void aVerySlowDiskOfTheLeaderCausesNoElectionAndNoEarlyReply() {
        Simulation simulation = new Simulation(1, 3);
        simulation.startAll();
        Simulation.Machine leader = awaitLeader(simulation);
        simulation.runFor(500);
        long term = leader.raft().term();
        leader.fixedFsyncDelay = 5_000;
        CompletableFuture<Reply> put = simulation.request(leader.id, "PUT a 1");
        simulation.runFor(4_900);
        assertFalse(put.isDone(), "the entry is not on the disk of the leader yet");
        simulation.runFor(200);
        assertEquals(new Reply.Ok(), put.getNow(null));
        assertEquals(leader, simulation.agreedLeader());
        assertEquals(term, leader.raft().term());
        assertEquals(List.of(), simulation.violations);
    }

    @Test
    void aVerySlowDiskOfAFollowerCausesNoElectionAndDoesNotStopTheCluster() {
        Simulation simulation = new Simulation(1, 3);
        simulation.startAll();
        Simulation.Machine leader = awaitLeader(simulation);
        simulation.runFor(500);
        long term = leader.raft().term();
        Simulation.Machine follower = simulation.machines.get(leader.id == 1 ? 2 : 1);
        follower.fixedFsyncDelay = 5_000;
        for (int i = 0; i < 100; i++) {
            assertEquals(new Reply.Ok(), execute(simulation, leader, "PUT a " + i));
        }
        simulation.runFor(20_000);
        assertEquals(leader, simulation.agreedLeader());
        assertEquals(term, leader.raft().term());
        assertEquals(leader.replica.store().snapshot(), follower.replica.store().snapshot());
        assertEquals(List.of(), simulation.violations);
    }
}
