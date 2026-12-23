package raftkv.raft;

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

    /** Heartbeat of the leader. */
    record AppendEntries(long term, int from) implements Message {}

    record AppendReply(long term, int from) implements Message {}
}
