package raftkv.raft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import org.junit.jupiter.api.Test;

class RaftLogTest {

    private static LogEntry entry(long index) {
        return new LogEntry(index, 1, 0, "GET a");
    }

    @Test
    void recoveredEntriesAreDurable() {
        RaftLog log = new RaftLog(List.of(entry(1), entry(2)));
        assertEquals(2, log.lastIndex());
        assertEquals(2, log.durableIndex());
        assertEquals(entry(2), log.get(2));
    }

    @Test
    void aNewEntryIsDurableOnlyAfterItsBatch() {
        RaftLog log = new RaftLog(List.of());
        log.append(entry(1), 1);
        assertEquals(1, log.lastIndex());
        assertEquals(0, log.durableIndex());
        log.batchDurable(1);
        assertEquals(1, log.durableIndex());
    }

    @Test
    void aReportCountsOnlyForEntriesOfItsBatch() {
        RaftLog log = new RaftLog(List.of());
        log.append(entry(1), 1);
        log.append(entry(2), 2);
        log.append(entry(3), 2);
        log.batchDurable(1);
        assertEquals(1, log.durableIndex());
        log.batchDurable(2);
        assertEquals(3, log.durableIndex());
    }

    @Test
    void indexesMustNotHaveGaps() {
        RaftLog log = new RaftLog(List.of(entry(1)));
        assertThrows(IllegalArgumentException.class, () -> log.append(entry(3), 1));
    }

    private static LogEntry entry(long index, long term) {
        return new LogEntry(index, term, 0, "GET a");
    }

    private static RaftLog logWithFourDurableEntries() {
        return new RaftLog(List.of(entry(1, 1), entry(2, 1), entry(3, 1), entry(4, 1)));
    }

    @Test
    void removingEntriesAlsoTakesBackThatTheyAreDurable() {
        RaftLog log = logWithFourDurableEntries();
        log.truncateFrom(3);
        assertEquals(2, log.lastIndex());
        assertEquals(2, log.durableIndex());
        log.append(entry(3, 2), 1);
        assertEquals(2, log.durableIndex());
    }

    /** Entry (5, term 2) is written, replaced by term 3 and then written again as (5, term 2). */
    @Test
    void aLateReportDoesNotCountForTheSameEntryWrittenAgain() {
        RaftLog log = logWithFourDurableEntries();
        log.append(entry(5, 2), 1);
        log.truncateFrom(5);
        log.append(entry(5, 3), 2);
        log.truncateFrom(5);
        log.append(entry(5, 2), 3);

        log.batchDurable(1); // index and term match, but this was the first write
        assertEquals(4, log.durableIndex());
        log.batchDurable(2);
        assertEquals(4, log.durableIndex());
        log.batchDurable(3);
        assertEquals(5, log.durableIndex());
    }

    @Test
    void aLateReportDoesNotCountForAShorterReplacement() {
        RaftLog log = logWithFourDurableEntries();
        log.append(entry(5, 2), 1);
        log.append(entry(6, 2), 1);
        log.truncateFrom(4);
        log.append(entry(4, 3), 2);
        log.batchDurable(1);
        assertEquals(3, log.durableIndex());
        log.batchDurable(2);
        assertEquals(4, log.durableIndex());
    }

    @Test
    void aSliceIsLimitedButNeverEmptyIfThereAreEntries() {
        RaftLog log = logWithFourDurableEntries();
        assertEquals(List.of(entry(2, 1), entry(3, 1)), log.slice(2, 2, 1_000));
        assertEquals(List.of(entry(2, 1)), log.slice(2, 100, 1));
        assertEquals(List.of(), log.slice(5, 100, 1_000));
    }
}
