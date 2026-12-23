package raftkv.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;
import raftkv.raft.RaftNode.Role;

/** The election rules of Figure 2, one node at a time. Everything counts as durable immediately. */
class RaftNodeTest {

    private static final int MAX_TIMEOUT = 1_000;

    private record Sent(int to, Message message) {}

    private final List<LogRecord> persisted = new ArrayList<>();
    private final List<Sent> immediately = new ArrayList<>();
    private final List<Sent> whenDurable = new ArrayList<>();
    private long now = 10_000;
    private RaftNode node;

    private final RaftNode.Output output = new RaftNode.Output() {
        @Override
        public long persist(LogRecord record) {
            persisted.add(record);
            return 1;
        }

        @Override
        public void send(int to, Message message) {
            immediately.add(new Sent(to, message));
        }

        @Override
        public void sendWhenDurable(int to, Message message) {
            whenDurable.add(new Sent(to, message));
        }
    };

    private void create(long term, int votedFor, LogEntry... entries) {
        node = new RaftNode(1, List.of(1, 2, 3), term, votedFor, List.of(entries), () -> now, new Random(1), output);
    }

    private static LogEntry entry(long index, long term) {
        return new LogEntry(index, term, 0, "GET a");
    }

    private void becomeCandidate() {
        now += MAX_TIMEOUT;
        node.tick();
        assertEquals(Role.CANDIDATE, node.role());
    }

    private void becomeLeader() {
        becomeCandidate();
        node.receive(new Message.VoteReply(node.term(), 1, true));
        node.receive(new Message.VoteReply(node.term(), 2, true));
        assertEquals(Role.LEADER, node.role());
    }

    private boolean voteFor(Message.RequestVote request) {
        node.receive(request);
        Sent reply = whenDurable.getLast();
        assertEquals(request.from(), reply.to());
        return ((Message.VoteReply) reply.message()).granted();
    }

    // --- starting an election

    @Test
    void waitsAtLeastTheMinimumTimeout() {
        create(0, 0);
        now += 499;
        node.tick();
        assertEquals(Role.FOLLOWER, node.role());
    }

    @Test
    void aTimeoutStartsAnElectionAndNothingIsSentBeforeTheVoteIsDurable() {
        create(4, 2, entry(1, 3));
        becomeCandidate();
        assertEquals(5, node.term());
        assertEquals(List.of(new LogRecord.State(5, 1)), persisted);
        assertEquals(List.of(), immediately);
        assertEquals(
                List.of(new Sent(2, new Message.RequestVote(5, 1, 1, 3)),
                        new Sent(3, new Message.RequestVote(5, 1, 1, 3)),
                        new Sent(1, new Message.VoteReply(5, 1, true))),
                whenDurable);
    }

    @Test
    void aCandidateWithoutMajorityTriesAgainInTheNextTerm() {
        create(0, 0);
        becomeCandidate();
        becomeCandidate();
        assertEquals(2, node.term());
        assertEquals(2, node.electionsStarted());
    }

    // --- counting votes

    @Test
    void aMajorityMakesALeader() {
        create(0, 0);
        becomeCandidate();
        node.receive(new Message.VoteReply(1, 1, true));
        assertEquals(Role.CANDIDATE, node.role());
        node.receive(new Message.VoteReply(1, 3, true));
        assertEquals(Role.LEADER, node.role());
        assertEquals(1, node.leaderId());
    }

    @Test
    void aDuplicatedReplyCountsOnce() {
        create(0, 0);
        becomeCandidate();
        node.receive(new Message.VoteReply(1, 2, true));
        node.receive(new Message.VoteReply(1, 2, true));
        assertEquals(Role.CANDIDATE, node.role());
    }

    @Test
    void refusalsAndVotesOfOldTermsDoNotCount() {
        create(0, 0);
        becomeCandidate();
        becomeCandidate();
        node.receive(new Message.VoteReply(2, 1, true));
        node.receive(new Message.VoteReply(1, 2, true));
        node.receive(new Message.VoteReply(2, 3, false));
        assertEquals(Role.CANDIDATE, node.role());
    }

    @Test
    void aNewLeaderAppendsAnEmptyEntryAndSendsHeartbeatsImmediately() {
        create(0, 0, entry(1, 0));
        becomeLeader();
        LogEntry last = node.log().get(2);
        assertEquals(new LogEntry(2, 1, last.timestamp(), RaftNode.NO_OP), last);
        assertEquals(new LogRecord.Entry(last), persisted.getLast());
        assertEquals(
                List.of(new Sent(2, new Message.AppendEntries(1, 1)), new Sent(3, new Message.AppendEntries(1, 1))),
                immediately);
    }

    @Test
    void aLeaderRepeatsHeartbeatsAndStartsNoElection() {
        create(0, 0);
        becomeLeader();
        immediately.clear();
        now += 99;
        node.tick();
        assertEquals(0, immediately.size());
        now += 1;
        node.tick();
        assertEquals(2, immediately.size());
        now += 10 * MAX_TIMEOUT;
        node.tick();
        assertEquals(Role.LEADER, node.role());
        assertEquals(1, node.term());
    }

    // --- giving votes

    @Test
    void votesOncePerTerm() {
        create(1, 0);
        assertEquals(true, voteFor(new Message.RequestVote(2, 2, 0, 0)));
        assertEquals(new LogRecord.State(2, 2), persisted.getLast());
        int records = persisted.size();
        assertEquals(false, voteFor(new Message.RequestVote(2, 3, 0, 0)));
        assertEquals(true, voteFor(new Message.RequestVote(2, 2, 0, 0)), "the same candidate may ask again");
        assertEquals(records, persisted.size(), "nothing new to store");
        assertEquals(true, voteFor(new Message.RequestVote(3, 3, 0, 0)), "a new term is a new vote");
    }

    @Test
    void remembersTheVoteFromBeforeTheRestart() {
        create(2, 3);
        assertEquals(false, voteFor(new Message.RequestVote(2, 2, 0, 0)));
        assertEquals(true, voteFor(new Message.RequestVote(2, 3, 0, 0)));
    }

    @Test
    void doesNotVoteForAnOldTerm() {
        create(5, 0);
        node.receive(new Message.RequestVote(4, 2, 9, 9));
        assertEquals(new Sent(2, new Message.VoteReply(5, 1, false)), whenDurable.getLast());
        assertEquals(List.of(), persisted);
    }

    @Test
    void comparesTheLastTermFirstAndThenTheLength() {
        create(5, 0, entry(1, 2), entry(2, 4));
        assertEquals(false, voteFor(new Message.RequestVote(6, 2, 9, 3)), "older last term, longer log");
        assertEquals(false, voteFor(new Message.RequestVote(7, 2, 1, 4)), "same last term, shorter log");
        assertEquals(true, voteFor(new Message.RequestVote(8, 2, 2, 4)), "same log");
        assertEquals(true, voteFor(new Message.RequestVote(9, 2, 3, 4)), "same last term, longer log");
        assertEquals(true, voteFor(new Message.RequestVote(10, 2, 1, 5)), "newer last term, shorter log");
    }

    // --- terms and timers

    @Test
    void aHigherTermMakesEveryRoleAFollower() {
        create(0, 0);
        becomeLeader();
        node.receive(new Message.AppendReply(7, 2));
        assertEquals(Role.FOLLOWER, node.role());
        assertEquals(7, node.term());
        assertEquals(RaftNode.NO_LEADER, node.leaderId());
        assertEquals(new LogRecord.State(7, LogRecord.NO_VOTE), persisted.getLast());

        becomeCandidate();
        node.receive(new Message.VoteReply(9, 2, false));
        assertEquals(Role.FOLLOWER, node.role());
        assertEquals(9, node.term());
    }

    @Test
    void aCandidateFollowsTheLeaderOfItsTerm() {
        create(0, 0);
        becomeCandidate();
        node.receive(new Message.AppendEntries(1, 3));
        assertEquals(Role.FOLLOWER, node.role());
        assertEquals(3, node.leaderId());
        assertEquals(new Sent(3, new Message.AppendReply(1, 1)), whenDurable.getLast());
    }

    @Test
    void anOldLeaderGetsTheNewTermAndDoesNotStopTheTimer() {
        create(5, 0);
        now += MAX_TIMEOUT;
        node.receive(new Message.AppendEntries(4, 2));
        assertEquals(new Sent(2, new Message.AppendReply(5, 1)), whenDurable.getLast());
        assertEquals(RaftNode.NO_LEADER, node.leaderId());
        node.tick();
        assertEquals(Role.CANDIDATE, node.role());
    }

    @Test
    void heartbeatsAndGivenVotesRestartTheTimer() {
        create(5, 0);
        now += MAX_TIMEOUT;
        node.receive(new Message.AppendEntries(5, 2));
        node.tick();
        assertEquals(Role.FOLLOWER, node.role());
        now += MAX_TIMEOUT;
        node.receive(new Message.RequestVote(6, 3, 0, 0));
        node.tick();
        assertEquals(Role.FOLLOWER, node.role());
    }

    @Test
    void aRefusedVoteDoesNotRestartTheTimer() {
        create(5, 0, entry(1, 5));
        now += MAX_TIMEOUT;
        node.receive(new Message.RequestVote(6, 3, 0, 0));
        assertEquals(Role.FOLLOWER, node.role());
        node.tick();
        assertEquals(Role.CANDIDATE, node.role());
    }

    @Test
    void aSecondLeaderInTheSameTermIsAFatalError() {
        create(0, 0);
        becomeLeader();
        assertThrows(IllegalStateException.class, () -> node.receive(new Message.AppendEntries(1, 2)));
    }
}
