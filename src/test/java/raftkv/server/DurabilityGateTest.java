package raftkv.server;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import raftkv.raft.LogRecord;

class DurabilityGateTest {

    private final List<DurabilityGate.Batch> written = new ArrayList<>();
    private final List<String> done = new ArrayList<>();
    private final DurabilityGate gate = new DurabilityGate(written::add);

    private static LogRecord record(long term) {
        return new LogRecord.State(term, 0);
    }

    @Test
    void runsImmediatelyIfEverythingIsOnDisk() {
        gate.whenDurable(() -> done.add("a"));
        assertEquals(List.of("a"), done);
    }

    @Test
    void waitsForRecordsThatAreNotEvenBeingWritten() throws Exception {
        gate.persist(record(1));
        gate.whenDurable(() -> done.add("a"));
        assertEquals(List.of(), done);
        gate.startWriting();
        assertEquals(List.of(), done);
        gate.batchDurable(1);
        assertEquals(List.of("a"), done);
    }

    @Test
    void waitsForTheBatchThatIsBeingWrittenEvenWithoutNewRecords() throws Exception {
        gate.persist(record(1));
        gate.startWriting();
        gate.whenDurable(() -> done.add("a"));
        assertEquals(List.of(), done);
        gate.batchDurable(1);
        assertEquals(List.of("a"), done);
    }

    @Test
    void releasesOnlyWhatBelongsToTheFinishedBatch() throws Exception {
        gate.persist(record(1));
        gate.whenDurable(() -> done.add("first"));
        gate.startWriting();
        gate.persist(record(2));
        gate.whenDurable(() -> done.add("second"));
        gate.startWriting();
        assertEquals(1, written.size(), "only one batch at a time");

        gate.batchDurable(1);
        assertEquals(List.of("first"), done);
        gate.startWriting();
        assertEquals(new DurabilityGate.Batch(2, List.of(record(2))), written.getLast());
        gate.batchDurable(2);
        assertEquals(List.of("first", "second"), done);
        assertEquals(2, gate.durableBatches());
    }

    @Test
    void persistReturnsTheNumberOfTheBatch() throws Exception {
        assertEquals(1, gate.persist(record(1)));
        assertEquals(1, gate.persist(record(2)));
        gate.startWriting();
        assertEquals(2, gate.persist(record(3)));
    }
}
