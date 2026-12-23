package raftkv.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;

/** The same seed must give exactly the same run, otherwise a failure cannot be repeated. */
class DeterminismTest {

    static String trace(long seed) {
        return String.join("\n", RandomElectionTest.run(seed, false).trace)
                + "\n" + String.join("\n", AcknowledgedWriteTest.run(seed, false).simulation().trace)
                + "\n" + String.join("\n", RandomReplicationTest.run(seed, false).simulation().trace);
    }

    @Test
    void theSameSeedGivesTheSameRun() {
        for (long seed = 1; seed <= 5; seed++) {
            assertEquals(trace(seed), trace(seed), "seed " + seed);
        }
    }

    @Test
    void differentSeedsGiveDifferentRuns() {
        assertNotEquals(trace(1), trace(2));
    }

    /**
     * Some collections, for example {@code Set.of}, change their order with every start of Java. Only a second
     * process can find that.
     */
    @Test
    void theSameSeedGivesTheSameRunInAnotherProcess() throws Exception {
        for (long seed = 1; seed <= 3; seed++) {
            Process process = new ProcessBuilder(
                            Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                            "-cp", System.getProperty("java.class.path"), "raftkv.sim.TraceMain", "" + seed)
                    .redirectErrorStream(true)
                    .start();
            String other = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            assertEquals(0, process.waitFor(), other);
            assertTrue(other.length() > 10_000, "the trace is too short to prove anything");
            assertEquals(trace(seed), other, "seed " + seed);
        }
    }
}
