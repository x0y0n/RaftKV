package raftkv.raft;

/** Something that must be stored on disk. */
public sealed interface LogRecord {

    /** Value of {@link State#votedFor} if the node has not voted. Real node ids start at 1. */
    int NO_VOTE = 0;

    /** Replaces the stored term and vote. */
    record State(long term, int votedFor) implements LogRecord {}

    /** Removes all entries from the index of this entry on, then appends it. */
    record Entry(LogEntry entry) implements LogRecord {}
}
