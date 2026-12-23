package raftkv.raft;

import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.function.LongSupplier;

/**
 * The Raft rules of one node (Figure 2 of the paper). It has no threads, sockets or files and reads no
 * clock by itself, so a test can control everything. Not thread-safe: only the event loop uses it.
 */
public final class RaftNode {

    public enum Role { FOLLOWER, CANDIDATE, LEADER }

    /** What the node wants to do with the outside world. */
    public interface Output {
        /** Stores a record with the next write batch and returns the number of this batch. */
        long persist(LogRecord record);

        /** Sends now. Only allowed for messages that promise nothing and reveal nothing that is not on disk. */
        void send(int to, Message message);

        /** Sends as soon as everything persisted so far is on disk. {@code to} may be this node itself. */
        void sendWhenDurable(int to, Message message);
    }

    public static final int NO_LEADER = 0;
    /** Command of the empty entry that every new leader appends. */
    public static final String NO_OP = "";

    private static final int MIN_ELECTION_TIMEOUT_MILLIS = 500;
    private static final int MAX_ELECTION_TIMEOUT_MILLIS = 1_000;
    private static final int HEARTBEAT_MILLIS = 100;

    private final int id;
    private final List<Integer> cluster;
    private final LongSupplier clock;
    private final Random random;
    private final Output output;

    // Persistent state: every change goes to disk before anybody hears about it.
    private long term;
    private int votedFor;
    private final RaftLog log;

    // Volatile state.
    private Role role = Role.FOLLOWER;
    private int leaderId = NO_LEADER;
    private long commitIndex;
    private final Set<Integer> votes = new HashSet<>();
    private long electionDeadline;
    private long heartbeatDeadline;
    private long electionsStarted;

    /**
     * @param cluster the ids of all nodes including this one
     * @param entries together with {@code term} and {@code votedFor}: the state that was found on disk
     * @param clock monotonic time in milliseconds
     */
    public RaftNode(int id, List<Integer> cluster, long term, int votedFor, List<LogEntry> entries,
            LongSupplier clock, Random random, Output output) {
        this.id = id;
        this.cluster = cluster;
        this.term = term;
        this.votedFor = votedFor;
        this.log = new RaftLog(entries);
        this.clock = clock;
        this.random = random;
        this.output = output;
        restartElectionTimer();
        if (cluster.size() == 1) {
            electionDeadline = clock.getAsLong(); // there is no leader to wait for
        }
    }

    /** Must be called regularly. Starts elections and sends heartbeats when it is time. */
    public void tick() {
        long now = clock.getAsLong();
        if (role == Role.LEADER) {
            if (now >= heartbeatDeadline) {
                sendHeartbeats();
            }
        } else if (now >= electionDeadline) {
            startElection();
        }
    }

    public void receive(Message message) {
        if (message.term() > term) {
            term = message.term();
            votedFor = LogRecord.NO_VOTE;
            persistState();
            role = Role.FOLLOWER;
            leaderId = NO_LEADER;
        }
        switch (message) {
            case Message.RequestVote request -> handleRequestVote(request);
            case Message.VoteReply reply -> handleVoteReply(reply);
            case Message.AppendEntries heartbeat -> handleAppendEntries(heartbeat);
            case Message.AppendReply reply -> { } // only its term matters, see above
        }
    }

    /** The batch with this number is on disk. */
    public void batchDurable(long batch) {
        log.batchDurable(batch);
        advanceCommitIndex();
    }

    /** Appends a command. Only allowed for the leader. Returns the index of the new entry. */
    public long append(String command, long timestamp) {
        if (role != Role.LEADER) {
            throw new IllegalStateException("only the leader may append");
        }
        LogEntry entry = new LogEntry(log.lastIndex() + 1, term, timestamp, command);
        log.append(entry, output.persist(new LogRecord.Entry(entry)));
        return entry.index();
    }

    // --- elections

    private void startElection() {
        term++;
        votedFor = id;
        persistState();
        role = Role.CANDIDATE;
        leaderId = NO_LEADER;
        votes.clear();
        electionsStarted++;
        restartElectionTimer();
        for (int peer : cluster) {
            if (peer != id) {
                output.sendWhenDurable(peer, new Message.RequestVote(term, id, log.lastIndex(), log.lastTerm()));
            }
        }
        // The own vote counts only when it is on disk, like the vote of every other node.
        output.sendWhenDurable(id, new Message.VoteReply(term, id, true));
    }

    private void handleRequestVote(Message.RequestVote request) {
        boolean granted = request.term() == term
                && (votedFor == LogRecord.NO_VOTE || votedFor == request.from())
                && isUpToDate(request);
        if (granted) {
            if (votedFor == LogRecord.NO_VOTE) {
                votedFor = request.from();
                persistState();
            }
            restartElectionTimer();
        }
        output.sendWhenDurable(request.from(), new Message.VoteReply(term, id, granted));
    }

    /** Section 5.4.1: a candidate must have at least our last entry. The term decides first, then the length. */
    private boolean isUpToDate(Message.RequestVote request) {
        if (request.lastLogTerm() != log.lastTerm()) {
            return request.lastLogTerm() > log.lastTerm();
        }
        return request.lastLogIndex() >= log.lastIndex();
    }

    private void handleVoteReply(Message.VoteReply reply) {
        if (role != Role.CANDIDATE || reply.term() != term || !reply.granted()) {
            return;
        }
        votes.add(reply.from()); // a set, so a duplicated reply counts once
        if (votes.size() > cluster.size() / 2) {
            becomeLeader();
        }
    }

    private void becomeLeader() {
        role = Role.LEADER;
        leaderId = id;
        append(NO_OP, 0);
        sendHeartbeats();
    }

    // --- leader and followers

    private void sendHeartbeats() {
        heartbeatDeadline = clock.getAsLong() + HEARTBEAT_MILLIS;
        for (int peer : cluster) {
            if (peer != id) {
                // Safe without waiting: the term is on disk, otherwise nobody would have voted for this node.
                output.send(peer, new Message.AppendEntries(term, id));
            }
        }
    }

    private void handleAppendEntries(Message.AppendEntries heartbeat) {
        if (heartbeat.term() == term) {
            if (role == Role.LEADER) {
                throw new IllegalStateException("nodes " + id + " and " + heartbeat.from() + " both lead term " + term);
            }
            role = Role.FOLLOWER;
            leaderId = heartbeat.from();
            restartElectionTimer();
        }
        output.sendWhenDurable(heartbeat.from(), new Message.AppendReply(term, id));
    }

    /** Only entries of the current term are committed by counting copies (section 5.4.2). */
    private void advanceCommitIndex() {
        // shortcut: only a cluster of one node can commit, until milestone 4 adds replication
        if (role == Role.LEADER && cluster.size() == 1
                && log.durableIndex() > commitIndex && log.get(log.durableIndex()).term() == term) {
            commitIndex = log.durableIndex();
        }
    }

    // --- helpers

    private void persistState() {
        output.persist(new LogRecord.State(term, votedFor));
    }

    private void restartElectionTimer() {
        int range = MAX_ELECTION_TIMEOUT_MILLIS - MIN_ELECTION_TIMEOUT_MILLIS;
        electionDeadline = clock.getAsLong() + MIN_ELECTION_TIMEOUT_MILLIS + random.nextInt(range);
    }

    public Role role() {
        return role;
    }

    public long term() {
        return term;
    }

    /** The known leader of the current term or {@link #NO_LEADER}. */
    public int leaderId() {
        return leaderId;
    }

    public long commitIndex() {
        return commitIndex;
    }

    public RaftLog log() {
        return log;
    }

    public long electionsStarted() {
        return electionsStarted;
    }
}
