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

    private static Message heartbeat(long term, int from) {
        return new Message.AppendEntries(term, from, 0, 0, List.of(), 0);
    }

    private static Message append(long term, long prevIndex, long prevTerm, long commit, LogEntry... entries) {
        return new Message.AppendEntries(term, 2, prevIndex, prevTerm, List.of(entries), commit);
    }

    private List<LogEntry> logEntries() {
        List<LogEntry> entries = new ArrayList<>();
        for (long index = 1; index <= node.log().lastIndex(); index++) {
            entries.add(node.log().get(index));
        }
        return entries;
    }

    /** What the leader sends to a peer with the next heartbeat. */
    private Message.AppendEntries nextHeartbeatTo(int peer) {
        immediately.clear();
        now += 100;
        node.tick();
        return immediately.stream().filter(sent -> sent.to() == peer)
                .map(sent -> (Message.AppendEntries) sent.message()).findFirst().orElseThrow();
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
                List.of(new Sent(2, new Message.AppendEntries(1, 1, 1, 0, List.of(last), 0)),
                        new Sent(3, new Message.AppendEntries(1, 1, 1, 0, List.of(last), 0))),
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
        node.receive(new Message.AppendRejected(7, 2, 0, 0));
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
        node.receive(heartbeat(1, 3));
        assertEquals(Role.FOLLOWER, node.role());
        assertEquals(3, node.leaderId());
        assertEquals(new Sent(3, new Message.AppendAccepted(1, 1, 0)), whenDurable.getLast());
    }

    @Test
    void anOldLeaderGetsTheNewTermAndDoesNotStopTheTimer() {
        create(5, 0);
        now += MAX_TIMEOUT;
        node.receive(heartbeat(4, 2));
        assertEquals(new Sent(2, new Message.AppendRejected(5, 1, 0, 0)), whenDurable.getLast());
        assertEquals(RaftNode.NO_LEADER, node.leaderId());
        node.tick();
        assertEquals(Role.CANDIDATE, node.role());
    }

    @Test
    void heartbeatsAndGivenVotesRestartTheTimer() {
        create(5, 0);
        now += MAX_TIMEOUT;
        node.receive(heartbeat(5, 2));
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
        assertThrows(IllegalStateException.class, () -> node.receive(heartbeat(1, 2)));
    }

    // --- follower: appending entries

    @Test
    void aFollowerAppendsMatchingEntriesAndReportsWhatTheMessageCovered() {
        create(1, 0, entry(1, 1));
        node.receive(append(1, 1, 1, 0, entry(2, 1), entry(3, 1)));
        assertEquals(List.of(entry(1, 1), entry(2, 1), entry(3, 1)), logEntries());
        assertEquals(List.of(new LogRecord.Entry(entry(2, 1)), new LogRecord.Entry(entry(3, 1))), persisted);
        assertEquals(new Sent(2, new Message.AppendAccepted(1, 1, 3)), whenDurable.getLast());
        assertEquals(List.of(), immediately, "the confirmation must wait for the disk");
    }

    @Test
    void aGapOrADifferentPreviousTermIsRejected() {
        create(3, 0, entry(1, 1), entry(2, 2));
        node.receive(append(3, 5, 3, 0, entry(6, 3)));
        assertEquals(new Sent(2, new Message.AppendRejected(3, 1, 5, 2)), whenDurable.getLast());
        node.receive(append(3, 2, 3, 0, entry(3, 3)));
        assertEquals(new Sent(2, new Message.AppendRejected(3, 1, 2, 2)), whenDurable.getLast());
        assertEquals(List.of(entry(1, 1), entry(2, 2)), logEntries(), "a rejection changes nothing");
    }

    @Test
    void aConflictReplacesTheEntryAndEverythingAfterIt() {
        create(3, 0, entry(1, 1), entry(2, 2), entry(3, 2), entry(4, 2));
        node.receive(append(3, 1, 1, 0, entry(2, 3)));
        assertEquals(List.of(entry(1, 1), entry(2, 3)), logEntries());
        assertEquals(List.of(new LogRecord.Entry(entry(2, 3))), persisted);
    }

    @Test
    void anOlderMessageNeverRemovesNewerMatchingEntries() {
        create(1, 0);
        node.receive(append(1, 0, 0, 0, entry(1, 1), entry(2, 1), entry(3, 1), entry(4, 1), entry(5, 1)));
        List<LogEntry> before = logEntries();
        int records = persisted.size();

        node.receive(append(1, 0, 0, 0, entry(1, 1), entry(2, 1))); // delayed: sent before 3 to 5 existed
        assertEquals(new Sent(2, new Message.AppendAccepted(1, 1, 2)), whenDurable.getLast());
        node.receive(append(1, 3, 1, 0)); // delayed heartbeat
        assertEquals(new Sent(2, new Message.AppendAccepted(1, 1, 3)), whenDurable.getLast());
        node.receive(append(1, 0, 0, 0, entry(1, 1), entry(2, 1), entry(3, 1), entry(4, 1), entry(5, 1))); // duplicate

        assertEquals(before, logEntries());
        assertEquals(records, persisted.size(), "nothing new to store");
    }

    /** The end of its own log may contain entries that the leader does not have. They must not be confirmed. */
    @Test
    void uncheckedEntriesAreNeitherConfirmedNorCommitted() {
        create(3, 0, entry(1, 1), entry(2, 2), entry(3, 2));
        node.receive(append(3, 1, 1, 9)); // the leader knows only that entry 1 matches
        assertEquals(new Sent(2, new Message.AppendAccepted(3, 1, 1)), whenDurable.getLast());
        assertEquals(1, node.commitIndex());
    }

    @Test
    void theCommitIndexOfAFollowerNeverMovesBack() {
        create(1, 0, entry(1, 1), entry(2, 1));
        node.receive(append(1, 2, 1, 2));
        assertEquals(2, node.commitIndex());
        node.receive(append(1, 1, 1, 1));
        assertEquals(2, node.commitIndex());
    }

    @Test
    void replacingACommittedEntryIsAFatalError() {
        create(1, 0, entry(1, 1), entry(2, 1));
        node.receive(append(1, 2, 1, 2));
        assertThrows(IllegalStateException.class, () -> node.receive(append(2, 1, 1, 2, entry(2, 2))));
    }

    // --- leader: tracking the followers

    @Test
    void aLeaderCommitsWithAMajorityAndTellsTheFollowers() {
        create(0, 0);
        becomeLeader(); // entry 1 is its empty entry
        node.batchDurable(1);
        assertEquals(0, node.commitIndex(), "its own disk is not a majority");
        node.receive(new Message.AppendAccepted(1, 2, 1));
        assertEquals(1, node.commitIndex());
        assertEquals(1, nextHeartbeatTo(3).leaderCommit());
    }

    /** Figure 8: copies of an entry of an older term do not commit it. An entry of the own term does, with all before. */
    @Test
    void anEntryOfAnOlderTermIsNotCommittedByCountingCopies() {
        create(3, 0, entry(1, 1), entry(2, 2));
        becomeLeader(); // term 4, entry 3
        node.batchDurable(1);
        node.receive(new Message.AppendAccepted(4, 2, 2));
        node.receive(new Message.AppendAccepted(4, 3, 2));
        assertEquals(0, node.commitIndex(), "entry 2 is on all nodes, but its term is 2");
        node.receive(new Message.AppendAccepted(4, 3, 3));
        assertEquals(3, node.commitIndex());
    }

    @Test
    void twoFollowersCanCommitBeforeTheDiskOfTheLeaderIsReady() {
        create(0, 0);
        becomeLeader();
        node.receive(new Message.AppendAccepted(1, 2, 1));
        assertEquals(0, node.commitIndex(), "the entry is not on the own disk yet, so this is only one copy");
        node.receive(new Message.AppendAccepted(1, 3, 1));
        assertEquals(1, node.commitIndex());
    }

    @Test
    void matchIndexNeverMovesBack() {
        create(0, 0);
        becomeLeader();
        node.append("GET b", 0);
        node.append("GET c", 0);
        node.receive(new Message.AppendAccepted(1, 2, 3));
        assertEquals(3, nextHeartbeatTo(2).prevLogIndex());
        node.receive(new Message.AppendAccepted(1, 2, 1)); // delayed
        assertEquals(3, nextHeartbeatTo(2).prevLogIndex());
        node.receive(new Message.AppendRejected(1, 2, 3, 0)); // delayed: cannot be true any more
        assertEquals(3, nextHeartbeatTo(2).prevLogIndex());
    }

    @Test
    void repliesFromOlderTermsAreIgnored() {
        create(0, 0);
        becomeLeader();
        node.append("GET b", 0);
        node.receive(new Message.RequestVote(2, 3, 9, 9)); // steps down
        becomeLeader(); // term 3, entry 3
        assertEquals(3, node.term());
        node.batchDurable(1);
        node.receive(new Message.AppendAccepted(1, 2, 3));
        assertEquals(0, node.commitIndex());
        node.receive(new Message.AppendAccepted(3, 2, 3));
        assertEquals(3, node.commitIndex());
    }

    @Test
    void aRejectionMovesOneStepBackOrToTheEndOfAShorterLog() {
        create(5, 0, entry(1, 1), entry(2, 2), entry(3, 3), entry(4, 4), entry(5, 5));
        becomeLeader(); // entry 6, assumes that the followers have 1 to 5
        node.receive(new Message.AppendRejected(6, 2, 5, 5));
        assertEquals(4, nextHeartbeatTo(2).prevLogIndex());
        node.receive(new Message.AppendRejected(6, 2, 5, 5)); // duplicate of the first rejection
        assertEquals(4, nextHeartbeatTo(2).prevLogIndex());
        node.receive(new Message.AppendRejected(6, 2, 4, 1));
        Message.AppendEntries next = nextHeartbeatTo(2);
        assertEquals(1, next.prevLogIndex());
        assertEquals(1, next.prevLogTerm());
        assertEquals(5, next.entries().size());
    }

    @Test
    void onlyOneRequestPerFollowerIsOpenAndTheHeartbeatRepeatsIt() {
        create(0, 0);
        becomeLeader();
        immediately.clear();
        node.append("GET b", 0);
        node.append("GET c", 0);
        assertEquals(List.of(), immediately, "the first request is not answered yet");
        node.receive(new Message.AppendAccepted(1, 2, 1));
        assertEquals(1, immediately.size());
        Message.AppendEntries batch = (Message.AppendEntries) immediately.getFirst().message();
        assertEquals(List.of("GET b", "GET c"), batch.entries().stream().map(LogEntry::command).toList());
        assertEquals(batch.entries(), nextHeartbeatTo(2).entries());
    }

    @Test
    void aMessageHasALimitedSize() {
        create(0, 0);
        becomeLeader();
        for (int i = 0; i < 20; i++) {
            node.append("x".repeat(100_000), 0);
        }
        node.receive(new Message.AppendAccepted(1, 2, 1));
        int size = nextHeartbeatTo(2).entries().size();
        assertEquals(true, size >= 1 && size <= 5, "entries: " + size);
    }
}
