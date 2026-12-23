package raftkv.storage;

import java.util.List;
import raftkv.raft.LogEntry;

/**
 * What the disk contained at the start.
 *
 * @param truncatedBytes size of a torn last write that was removed, normally 0
 */
public record RecoveredLog(long term, int votedFor, List<LogEntry> entries, long truncatedBytes) {}
