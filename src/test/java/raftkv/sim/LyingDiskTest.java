package raftkv.sim;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;

/**
 * Tests the tests: the disk reports "durable" before the fsync, so nodes acknowledge too early. If the
 * simulated crashes did not really lose data, nobody would notice. These tests prove that we notice.
 */
class LyingDiskTest {

    @Test
    void acknowledgedWritesAreLostAndTheCheckFindsIt() {
        long found = LongStream.rangeClosed(1, 20)
                .filter(seed -> !AcknowledgedWriteTest.run(seed, true).missing().isEmpty())
                .count();
        assertTrue(found > 0, "no lost write was found in 20 runs");
    }

    @Test
    void nodesVoteTwiceAndTheCheckFindsIt() {
        assertFound("voted twice in term");
    }

    @Test
    void termsAreRevealedTooEarlyAndTheCheckFindsIt() {
        assertFound("before it was on disk");
    }

    @Test
    void aClusterLosesAcknowledgedWritesAndTheCheckFindsIt() {
        for (long seed = 1; seed <= 100; seed++) {
            RandomReplicationTest.Run run = RandomReplicationTest.run(seed, true);
            boolean found = run.simulation().violations.stream().anyMatch(text -> text.contains("copies on disk"));
            if (found) {
                return;
            }
        }
        throw new AssertionError("no entry was committed too early in 100 runs");
    }

    private static void assertFound(String violation) {
        for (long seed = 1; seed <= 300; seed++) {
            List<String> violations = RandomElectionTest.run(seed, true).violations;
            if (violations.stream().anyMatch(text -> text.contains(violation))) {
                return;
            }
        }
        throw new AssertionError("\"" + violation + "\" was not found in 300 runs");
    }
}
