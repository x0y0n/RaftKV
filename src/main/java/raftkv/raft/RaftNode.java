package raftkv.raft;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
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
    public static final int MAX_ENTRIES_PER_MESSAGE = 1_000;
    private static final int MAX_CHARACTERS_PER_MESSAGE = 512 * 1_024;

    private static final int MIN_ELECTION_TIMEOUT_MILLIS = 500;
    private static final int MAX_ELECTION_TIMEOUT_MILLIS = 1_000;
    private static final int HEARTBEAT_MILLIS = 100;

    /** What the leader knows about one follower. */
    private static final class Progress {
        /** The first entry of the next request. A guess that rejections correct. */
        long nextIndex;
        /** The follower certainly has all entries up to here on disk. Never decreases. */
        long matchIndex;
        /** The last entry that the open request covers. */
        long sentUpTo;
        /** A request was sent and not answered yet. */
        boolean waiting;

        Progress(long nextIndex) {
            this.nextIndex = nextIndex;
        }
    }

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
    private final Map<Integer, Progress> followers = new HashMap<>(); // only valid while this node leads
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
            case Message.AppendEntries request -> handleAppendEntries(request);
            case Message.AppendAccepted reply -> handleAccepted(reply);
            case Message.AppendRejected reply -> handleRejected(reply);
        }
    }

    /** The batch with this number is on disk. */
    public void batchDurable(long batch) {
        log.batchDurable(batch);
        advanceCommitIndex();
    }

    /** Appends a command and sends it to the followers. Only allowed for the leader. Returns the index of the new entry. */
    public long append(String command, long timestamp) {
        if (role != Role.LEADER) {
            throw new IllegalStateException("only the leader may append");
        }
        LogEntry entry = new LogEntry(log.lastIndex() + 1, term, timestamp, command);
        store(entry);
        for (int peer : cluster) {
            if (peer != id && !followers.get(peer).waiting) {
                sendEntries(peer);
            }
        }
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
        followers.clear();
        for (int peer : cluster) {
            if (peer != id) {
                followers.put(peer, new Progress(log.lastIndex() + 1));
            }
        }
        heartbeatDeadline = clock.getAsLong() + HEARTBEAT_MILLIS;
        append(NO_OP, 0); // also tells the others who leads
    }

    // --- leader

    private void sendHeartbeats() {
        heartbeatDeadline = clock.getAsLong() + HEARTBEAT_MILLIS;
        for (int peer : cluster) {
            if (peer != id) {
                sendEntries(peer);
            }
        }
    }

    /**
     * Sends everything the follower does not have yet, up to the size limit. There is only one open request per
     * follower, so new entries wait and share the next one. The heartbeat repeats a request that got lost.
     */
    private void sendEntries(int peer) {
        Progress progress = followers.get(peer);
        long previous = progress.nextIndex - 1;
        List<LogEntry> entries =
                log.slice(progress.nextIndex, MAX_ENTRIES_PER_MESSAGE, MAX_CHARACTERS_PER_MESSAGE);
        progress.sentUpTo = previous + entries.size();
        progress.waiting = true;
        // Safe without waiting: the term is on disk, otherwise nobody would have voted for this node.
        output.send(peer, new Message.AppendEntries(
                term, id, previous, termAt(previous), entries, commitIndex));
    }

    private void handleAccepted(Message.AppendAccepted reply) {
        if (role != Role.LEADER || reply.term() != term) {
            return;
        }
        Progress progress = followers.get(reply.from());
        progress.matchIndex = Math.max(progress.matchIndex, reply.matchIndex()); // replies may be late
        progress.nextIndex = Math.max(progress.nextIndex, progress.matchIndex + 1);
        advanceCommitIndex();
        if (progress.waiting && progress.matchIndex >= progress.sentUpTo) {
            progress.waiting = false;
            if (progress.nextIndex <= log.lastIndex()) {
                sendEntries(reply.from());
            }
        }
    }

    private void handleRejected(Message.AppendRejected reply) {
        if (role != Role.LEADER || reply.term() != term) {
            return;
        }
        Progress progress = followers.get(reply.from());
        boolean outdated = reply.prevLogIndex() != progress.nextIndex - 1
                || reply.prevLogIndex() <= progress.matchIndex;
        if (!outdated) {
            // One step back, or directly to the end of a shorter log.
            progress.nextIndex = Math.max(
                    progress.matchIndex + 1, Math.min(reply.prevLogIndex(), reply.lastLogIndex() + 1));
            sendEntries(reply.from());
        }
    }

    /**
     * Commits the last entry that is on the disks of a majority, and with it all entries before. Only an entry of
     * the current term may be counted (section 5.4.2): copies of an older entry can still be replaced, see Figure 8.
     */
    private void advanceCommitIndex() {
        if (role != Role.LEADER) {
            return;
        }
        long[] onDisk = cluster.stream()
                .mapToLong(node -> node == id ? log.durableIndex() : followers.get(node).matchIndex)
                .sorted()
                .toArray();
        long onMajority = onDisk[(onDisk.length - 1) / 2];
        if (onMajority > commitIndex && log.get(onMajority).term() == term) {
            commitIndex = onMajority;
        }
    }

    // --- followers

    private void handleAppendEntries(Message.AppendEntries request) {
        if (request.term() == term) {
            if (role == Role.LEADER) {
                throw new IllegalStateException("nodes " + id + " and " + request.from() + " both lead term " + term);
            }
            role = Role.FOLLOWER;
            leaderId = request.from();
            restartElectionTimer();
        }
        long previous = request.prevLogIndex();
        if (request.term() < term || previous > log.lastIndex() || termAt(previous) != request.prevLogTerm()) {
            output.sendWhenDurable(
                    request.from(), new Message.AppendRejected(term, id, previous, log.lastIndex()));
            return;
        }
        request.entries().forEach(this::appendOrReplace);
        // Entries after this one were not checked, they may be left over from an old leader.
        long matchIndex = previous + request.entries().size();
        commitIndex = Math.max(commitIndex, Math.min(request.leaderCommit(), matchIndex));
        output.sendWhenDurable(request.from(), new Message.AppendAccepted(term, id, matchIndex));
    }

    /** Removes entries only at a real conflict. An old message must not cut off newer entries. */
    private void appendOrReplace(LogEntry entry) {
        if (entry.index() <= log.lastIndex()) {
            if (log.get(entry.index()).term() == entry.term()) {
                return; // same index and term: the same entry
            }
            if (entry.index() <= commitIndex) {
                throw new IllegalStateException("the leader wants to replace the committed entry " + entry.index());
            }
            log.truncateFrom(entry.index());
        }
        store(entry);
    }

    // --- helpers

    private void store(LogEntry entry) {
        log.append(entry, output.persist(new LogRecord.Entry(entry)));
    }

    /** Index 0 is the place before the first entry. */
    private long termAt(long index) {
        return index == 0 ? 0 : log.get(index).term();
    }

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
