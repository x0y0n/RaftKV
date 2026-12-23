package raftkv.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Random;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import raftkv.raft.LogEntry;
import raftkv.raft.LogRecord;
import raftkv.raft.Message;
import raftkv.raft.RaftNode.Role;

/** The election cases that every Raft implementation must get right, one by one. */
class ElectionTest {

    static LongStream seeds() {
        return Seeds.all();
    }

    private static LogRecord entry(long index, long term) {
        return new LogRecord.Entry(new LogEntry(index, term, 0, ""));
    }

    // --- no second vote after a restart

    /** Only node 2 runs. The test plays the candidates 1 and 3. All of this takes less than one timeout. */
    @ParameterizedTest
    @EnumSource(Simulation.Crash.class)
    void aNodeThatRestartsAfterVotingDoesNotVoteForSomeoneElse(Simulation.Crash crash) {
        Simulation simulation = new Simulation(1, 3);
        simulation.start(2);
        simulation.deliver(2, new Message.RequestVote(5, 1, 0, 0));
        assertTrue(simulation.runUntil(() -> !simulation.sent.isEmpty(), 100));
        assertEquals(new Simulation.Sent(1, new Message.VoteReply(5, 2, true)), simulation.sent.getLast());

        simulation.crash(2, crash);
        simulation.start(2);
        simulation.deliver(2, new Message.RequestVote(5, 3, 0, 0));
        assertEquals(new Simulation.Sent(3, new Message.VoteReply(5, 2, false)), simulation.sent.getLast());

        // The first candidate may ask again, for example because the reply was lost.
        simulation.deliver(2, new Message.RequestVote(5, 1, 0, 0));
        assertEquals(new Simulation.Sent(1, new Message.VoteReply(5, 2, true)), simulation.sent.getLast());
        assertEquals(List.of(), simulation.violations);
    }

    @Test
    void aVoteThatWasNotOnDiskBeforeTheCrashWasNeverSent() {
        Simulation simulation = new Simulation(1, 3);
        simulation.start(2);
        simulation.deliver(2, new Message.RequestVote(5, 1, 0, 0));
        simulation.crash(2, Simulation.Crash.POWER_LOSS); // the fsync takes at least 1 ms
        simulation.runFor(100);
        assertEquals(List.of(), simulation.sent);
    }

    // --- a node with an outdated log must not win

    @ParameterizedTest(name = "seed {0}")
    @MethodSource("seeds")
    void aNodeWithAnOlderLastTermNeverWins(long seed) throws Exception {
        Simulation simulation = new Simulation(seed, 3);
        List<LogRecord> current = List.of(new LogRecord.State(3, 0), entry(1, 1), entry(2, 3));
        // Longer, but the last term decides first. Its own term is even higher.
        List<LogRecord> outdated = List.of(new LogRecord.State(7, 0), entry(1, 1), entry(2, 2), entry(3, 2), entry(4, 2));
        checkNodeThreeNeverWins(simulation, seed, current, outdated);
    }

    @ParameterizedTest(name = "seed {0}")
    @MethodSource("seeds")
    void aNodeWithAShorterLogNeverWins(long seed) throws Exception {
        Simulation simulation = new Simulation(seed, 3);
        List<LogRecord> current = List.of(new LogRecord.State(3, 0), entry(1, 1), entry(2, 3), entry(3, 3));
        List<LogRecord> outdated = List.of(new LogRecord.State(3, 0), entry(1, 1), entry(2, 3));
        checkNodeThreeNeverWins(simulation, seed, current, outdated);
    }

    private static void checkNodeThreeNeverWins(
            Simulation simulation, long seed, List<LogRecord> current, List<LogRecord> outdated) throws Exception {
        simulation.prepareDisk(1, current);
        simulation.prepareDisk(2, current);
        simulation.prepareDisk(3, outdated);
        // Node 3 always has the first timeout, so it always tries.
        simulation.start(3, fixedFirstTimeout(0, seed));
        simulation.start(1, fixedFirstTimeout(400, seed + 1));
        simulation.start(2, fixedFirstTimeout(500, seed + 2));
        boolean won = simulation.runUntil(simulation.machines.get(3)::isLeader, 20_000);
        Seeds.check(!won, "the node with the outdated log won", seed, simulation);
        Seeds.check(simulation.sent.stream().anyMatch(sent ->
                sent.message() instanceof Message.RequestVote request && request.from() == 3),
                "node 3 never tried to win", seed, simulation);
        Seeds.check(simulation.agreedLeader() != null, "no other node won", seed, simulation);
        Seeds.check(simulation.violations.isEmpty(), "a rule was broken", seed, simulation);
    }

    // --- an old leader comes back

    @ParameterizedTest(name = "seed {0}")
    @MethodSource("seeds")
    void anOldLeaderStepsDownAfterAPartition(long seed) {
        Simulation simulation = new Simulation(seed, 3);
        simulation.startAll();
        Seeds.check(simulation.runUntil(() -> simulation.agreedLeader() != null, 20_000), "no first leader", seed,
                simulation);
        Simulation.Machine old = simulation.agreedLeader();
        long oldTerm = old.raft().term();

        simulation.isolate(old.id);
        Seeds.check(simulation.runUntil(() -> simulation.machines.values().stream()
                .anyMatch(machine -> machine != old && machine.isLeader()), 20_000), "no second leader", seed,
                simulation);
        // Two leaders at the same time are allowed, but only in different terms.
        Seeds.check(old.isLeader() && old.raft().term() == oldTerm, "the old leader should not know yet", seed,
                simulation);
        simulation.runFor(1_000);

        simulation.healNetwork();
        simulation.runFor(1_000);
        Simulation.Machine leader = simulation.agreedLeader();
        Seeds.check(leader != null && leader != old, "the new leader must stay leader", seed, simulation);
        Seeds.check(old.raft().role() == Role.FOLLOWER && old.raft().term() > oldTerm, "the old leader must follow",
                seed, simulation);
        Seeds.check(simulation.violations.isEmpty(), "a rule was broken", seed, simulation);
    }

    // --- split vote

    @ParameterizedTest(name = "seed {0}")
    @MethodSource("seeds")
    void aSplitVoteIsResolvedByRandomTimeouts(long seed) {
        Simulation simulation = new Simulation(seed, 3);
        // Node 3 is down. Nodes 1 and 2 time out together and vote for themselves.
        simulation.start(1, fixedFirstTimeout(0, seed));
        simulation.start(2, fixedFirstTimeout(0, seed + 1_000));
        simulation.runFor(530);
        for (int id : List.of(1, 2)) {
            var raft = simulation.machines.get(id).raft();
            Seeds.check(raft.role() == Role.CANDIDATE && raft.term() == 1, "expected a split vote", seed, simulation);
        }

        Seeds.check(simulation.runUntil(() -> simulation.agreedLeader() != null, 20_000), "the split vote was not"
                + " resolved", seed, simulation);
        assertNotEquals(1, simulation.agreedLeader().raft().term());
        Seeds.check(simulation.violations.isEmpty(), "a rule was broken", seed, simulation);
    }

    /** The first timeout is 500 ms plus the given time, all later ones are random. */
    private static Random fixedFirstTimeout(int extraMillis, long seed) {
        return new Random(seed) {
            private static final long serialVersionUID = 1L;
            private boolean first = true;

            @Override
            public int nextInt(int bound) {
                if (first) {
                    first = false;
                    return extraMillis;
                }
                return super.nextInt(bound);
            }
        };
    }
}
