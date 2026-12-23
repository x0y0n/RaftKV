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
}
