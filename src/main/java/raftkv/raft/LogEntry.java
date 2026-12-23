package raftkv.raft;

/**
 * One entry of the replicated log. Index and term identify it.
 *
 * @param timestamp wall-clock time in milliseconds of the leader that created the entry
 * @param command text that Raft stores but does not look into
 */
public record LogEntry(long index, long term, long timestamp, String command) {}
