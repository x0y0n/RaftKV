package raftkv.sim;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import raftkv.check.LinearizabilityChecker;

/**
 * Five clients use the same three keys while everything fails. Only their view is checked, not the log. There is no
 * TTL and enough space for all keys, because expiry and eviction would look like lost writes.
 */
class LinearizabilityTest {

    private static final long FAULTY_MILLIS = 30_000;

    static LongStream seeds() {
        return Seeds.all();
    }

    record Run(Simulation simulation, History history) {
        String problem() {
            return LinearizabilityChecker.findProblem(history.seenByClients());
        }
    }

    static Run run(long seed, boolean readsWithoutLog) {
        Simulation simulation = new Simulation(seed, seed % 2 == 0 ? 5 : 3);
        simulation.readsWithoutLog = readsWithoutLog;
        simulation.startAll();
        simulation.addAllFaults(FAULTY_MILLIS);
        // The clients give up early, so that some outcomes stay unknown.
        History history = new History(
                simulation, 5, History.Commands.WITHOUT_TTL, 3_000, FAULTY_MILLIS + 5_000);
        simulation.runFor(FAULTY_MILLIS);
        simulation.stopFaults();
        simulation.runFor(15_000);
        return new Run(simulation, history);
    }

    @ParameterizedTest(name = "seed {0}")
    @MethodSource("seeds")
    void theClientsSeeALinearizableHistory(long seed) {
        Run run = run(seed, false);
        String problem = run.problem();
        Seeds.check(problem == null, problem, seed, run.simulation());
        Seeds.check(run.history().acknowledged() >= 50,
                "too harmless, acknowledged: " + run.history().acknowledged(), seed, run.simulation());
    }

    @Test
    void theRunsReallyContainTheInterestingCases() {
        long unknown = 0;
        long overlapping = 0;
        for (long seed = 1; seed <= 20; seed++) {
            History history = run(seed, false).history();
            unknown += history.unknown();
            overlapping += overlappingWrites(history.operations);
        }
        assertTrue(unknown > 50, "unknown outcomes: " + unknown);
        assertTrue(overlapping > 1_000, "operations that overlap a write of the same key: " + overlapping);
    }

    static long overlappingWrites(List<History.Operation> operations) {
        return operations.stream().filter(one -> operations.stream().anyMatch(write -> write != one
                && !write.line.startsWith("GET ") && write.start < one.end && one.start < write.end
                && key(write).equals(key(one)))).count();
    }

    private static String key(History.Operation operation) {
        return operation.line.replaceFirst("^(@\\S+ )?\\w+ (\\S+).*", "$2");
    }

    /** Tests the test: this leader does not notice that there is a newer one, so its reads are outdated. */
    @Test
    void aLeaderThatAnswersReadsWithoutTheLogIsCaught() {
        for (long seed = 1; seed <= 100; seed++) {
            if (run(seed, true).problem() != null) {
                return;
            }
        }
        throw new AssertionError("no stale read was found in 100 runs");
    }
}
