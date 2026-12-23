package raftkv.raft;

import java.util.List;

/**
 * What nodes send to each other. Replies are normal messages too, so nobody ever waits for an answer.
 * Every message contains the term of its sender.
 */
public sealed interface Message {

    long term();

    /** The id of the sender. */
    int from();

    /** A candidate asks for a vote. The last entry shows how up to date its log is. */
    record RequestVote(long term, int from, long lastLogIndex, long lastLogTerm) implements Message {}

    record VoteReply(long term, int from, boolean granted) implements Message {}

    /**
     * The leader sends entries, or none as a heartbeat.
     *
     * @param prevLogIndex the entry directly before {@code entries}. The receiver must have it with the same term.
     */
    record AppendEntries(long term, int from, long prevLogIndex, long prevLogTerm, List<LogEntry> entries,
            long leaderCommit) implements Message {}

    /** @param matchIndex the last entry that the request contained or checked, not the end of the sender's log */
    record AppendAccepted(long term, int from, long matchIndex) implements Message {}

    /**
     * @param prevLogIndex the same field of the rejected request
     * @param lastLogIndex the end of the sender's log
     */
    record AppendRejected(long term, int from, long prevLogIndex, long lastLogIndex) implements Message {}
}
