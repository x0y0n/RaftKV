package raftkv.storage;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import raftkv.raft.LogEntry;
import raftkv.raft.LogRecord;

class LogFileTest {

    @TempDir
    Path dir;

    private Path file;

    @BeforeEach
    void setUp() {
        file = dir.resolve("raft.log");
    }

    private static LogRecord entry(long index, long term) {
        return new LogRecord.Entry(logEntry(index, term));
    }

    private static LogEntry logEntry(long index, long term) {
        return new LogEntry(index, term, 1_000 + index, "PUT key" + index + " ü" + term);
    }

    private RecoveredLog recover() throws IOException {
        try (LogFile log = LogFile.open(dir)) {
            return log.recovered();
        }
    }

    private void append(LogRecord... records) throws IOException {
        try (LogFile log = LogFile.open(dir)) {
            log.append(List.of(records));
        }
    }

    /** Writes three frames and returns the file size after each of them. */
    private int[] writeThreeFrames() throws IOException {
        int[] ends = new int[3];
        for (int i = 0; i < 3; i++) {
            append(entry(i + 1, 1));
            ends[i] = (int) Files.size(file);
        }
        return ends;
    }

    @Test
    void aNewLogIsEmpty() throws Exception {
        assertEquals(new RecoveredLog(0, LogRecord.NO_VOTE, List.of(), 0), recover());
    }

    @Test
    void createsMissingDirectories() throws Exception {
        Path nested = dir.resolve("a").resolve("b");
        LogFile.open(nested).close();
        assertTrue(Files.exists(nested.resolve("raft.log")));
    }

    @Test
    void recoversTermVoteAndEntries() throws Exception {
        try (LogFile log = LogFile.open(dir)) {
            log.append(List.of(new LogRecord.State(1, 2), entry(1, 1), entry(2, 1)));
            log.append(List.of(new LogRecord.State(5, LogRecord.NO_VOTE)));
            log.append(List.of(new LogRecord.State(5, 3), entry(3, 5)));
        }
        assertEquals(
                new RecoveredLog(5, 3, List.of(logEntry(1, 1), logEntry(2, 1), logEntry(3, 5)), 0), recover());
    }

    @Test
    void canBeContinuedAfterRecovery() throws Exception {
        writeThreeFrames();
        assertEquals(List.of(logEntry(1, 1), logEntry(2, 1), logEntry(3, 1)), recover().entries());
    }

    @Test
    void anEntryReplacesEverythingFromItsIndexOn() throws Exception {
        append(entry(1, 1), entry(2, 1), entry(3, 1));
        append(entry(2, 2));
        assertEquals(List.of(logEntry(1, 1), logEntry(2, 2)), recover().entries());
    }

    @Test
    void storesVeryLongCommands() throws Exception {
        LogEntry large = new LogEntry(1, 1, 0, "😀\n".repeat(50_000));
        append(new LogRecord.Entry(large));
        assertEquals(List.of(large), recover().entries());
    }

    // --- torn and damaged files

    @Test
    void aLastFrameCutAtAnyByteIsRemovedAndTheLogStaysUsable() throws Exception {
        int[] ends = writeThreeFrames();
        byte[] complete = Files.readAllBytes(file);
        for (int length = ends[1] + 1; length < ends[2]; length++) {
            Files.write(file, Arrays.copyOf(complete, length));
            RecoveredLog recovered = recover();
            assertEquals(List.of(logEntry(1, 1), logEntry(2, 1)), recovered.entries(), "cut at " + length);
            assertEquals(length - ends[1], recovered.truncatedBytes());
            assertEquals(ends[1], Files.size(file));

            append(entry(3, 1));
            assertArrayEquals(complete, Files.readAllBytes(file));
        }
    }

    @Test
    void aLastFrameWithMissingDataIsRemoved() throws Exception {
        // After a power failure, the file may already have its new size while the end still contains zeros.
        int[] ends = writeThreeFrames();
        byte[] complete = Files.readAllBytes(file);
        for (int from = ends[1]; from < ends[2] - 1; from++) {
            byte[] zeros = complete.clone();
            Arrays.fill(zeros, from, ends[2], (byte) 0);
            Files.write(file, zeros);
            assertEquals(List.of(logEntry(1, 1), logEntry(2, 1)), recover().entries(), "zeros from " + from);
        }
    }

    @Test
    void theOnlyFrameMayBeTorn() throws Exception {
        append(entry(1, 1));
        Files.write(file, Arrays.copyOf(Files.readAllBytes(file), 20));
        assertEquals(new RecoveredLog(0, LogRecord.NO_VOTE, List.of(), 20), recover());
    }

    @Test
    void damageBeforeAValidFrameRefusesToStartAndChangesNothing() throws Exception {
        int[] ends = writeThreeFrames();
        byte[] complete = Files.readAllBytes(file);
        for (int position = 0; position < ends[1]; position++) {
            byte[] damaged = complete.clone();
            damaged[position] ^= 0x10;
            Files.write(file, damaged);
            assertThrows(CorruptLogException.class, this::recover, "damaged byte " + position);
            assertArrayEquals(damaged, Files.readAllBytes(file));
        }
    }

    @Test
    void aGapInTheIndexesRefusesToStart() throws Exception {
        append(entry(1, 1));
        append(entry(3, 1));
        assertThrows(CorruptLogException.class, this::recover);
    }

    // --- order of writes and fsyncs

    @Test
    void appendWritesOneFrameAndThenSyncsOnce() throws Exception {
        FaultyChannel channel = new FaultyChannel(file);
        try (LogFile log = channel.openLog()) {
            channel.operations.clear();
            log.append(List.of(entry(1, 1), entry(2, 1), entry(3, 1)));
            assertEquals(List.of("write 0 " + channel.size(), "fsync"), channel.operations);
        }
    }

    @Test
    void handlesPartialWrites() throws Exception {
        FaultyChannel channel = new FaultyChannel(file);
        channel.maxBytesPerWrite = 7;
        try (LogFile log = channel.openLog()) {
            log.append(List.of(entry(1, 1)));
            log.append(List.of(entry(2, 1)));
        }
        assertEquals(List.of(logEntry(1, 1), logEntry(2, 1)), recover().entries());
    }

    @Test
    void recoveryWritesTheLastFrameAgainBeforeItCountsAsDurable() throws Exception {
        int[] ends = writeThreeFrames();
        byte[] before = Files.readAllBytes(file);
        FaultyChannel channel = new FaultyChannel(file);
        try (LogFile log = channel.openLog()) {
            assertEquals(3, log.recovered().entries().size());
            assertEquals(List.of("write " + ends[1] + " " + (ends[2] - ends[1]), "fsync"), channel.operations);
        }
        assertArrayEquals(before, Files.readAllBytes(file));
    }

    @Test
    void recoveryRemovesATornFrameBeforeTheFsync() throws Exception {
        int[] ends = writeThreeFrames();
        Files.write(file, Arrays.copyOf(Files.readAllBytes(file), ends[2] - 1));
        FaultyChannel channel = new FaultyChannel(file);
        channel.openLog().close();
        assertEquals(
                List.of("truncate " + ends[1], "write " + ends[0] + " " + (ends[1] - ends[0]), "fsync"),
                channel.operations);
    }

    @Test
    void aFailedFsyncDuringRecoveryIsReported() throws Exception {
        writeThreeFrames();
        try (FaultyChannel channel = new FaultyChannel(file)) {
            channel.failFsync = true;
            assertThrows(IOException.class, channel::openLog);
            assertEquals(1, channel.fsyncs());
        }
    }

    // --- locking

    @Test
    void onlyOneProcessMayUseTheDirectory() throws Exception {
        LogFile first = LogFile.open(dir);
        IOException e = assertThrows(IOException.class, () -> LogFile.open(dir));
        assertTrue(e.getMessage().contains("already in use"), e.getMessage());
        first.close();
        LogFile.open(dir).close();
    }
}
