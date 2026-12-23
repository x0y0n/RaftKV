package raftkv.sim;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Clients read and write while messages are lost, delayed, duplicated and reordered, the network is split and
 * nodes crash, all in the same run. Odd seeds use three nodes, even seeds five.
 */
class RandomReplicationTest {

    private static final long FAULTY_MILLIS = 30_000;

    record Run(Simulation simulation, History history, boolean converged) {}

    static LongStream seeds() {
        return Seeds.all();
    }

    static Run run(long seed, boolean lyingDisk) {
        Simulation simulation = new Simulation(seed, seed % 2 == 0 ? 5 : 3);
        simulation.lyingDisk = lyingDisk;
        simulation.lossRate = 0.05;
        simulation.duplicateRate = 0.1;
        simulation.maxNetworkDelay = 40;
        simulation.veryLateRate = 0.02;
        simulation.maxFsyncDelay = 20;
        simulation.powerLossDuringWriteRate = 0.003;
        simulation.startAll();
        simulation.scheduleRandomFaults(FAULTY_MILLIS);
        History history = new History(simulation, 4, FAULTY_MILLIS + 5_000);
        simulation.runFor(FAULTY_MILLIS);
        simulation.stopFaults();
        simulation.runFor(10_000);
        boolean converged = simulation.runUntil(simulation::converged, 20_000);
        return new Run(simulation, history, converged);
    }

    @ParameterizedTest(name = "seed {0}")
    @MethodSource("seeds")
    void nothingAcknowledgedIsLostAndAllResultsAreLinearizable(long seed) {
        Run run = run(seed, false);
        Simulation simulation = run.simulation();
        Seeds.check(simulation.violations.isEmpty(), "a safety rule was broken", seed, simulation);
        Seeds.check(run.converged(), "the nodes did not become equal after healing", seed, simulation);
        List<String> problems = run.history().check(simulation.committedEntries());
        Seeds.check(problems.isEmpty(), "wrong history: " + problems, seed, simulation);

        // Every single run must be a real test.
        Seeds.check(run.history().acknowledged() >= 50,
                "too harmless, acknowledged: " + run.history().acknowledged(), seed, simulation);
        Seeds.check(simulation.leadersElected() >= 2,
                "too harmless, leaders: " + simulation.leadersElected(), seed, simulation);
    }

    @Test
    void theRunsReallyContainTheInterestingCases() {
        long acknowledged = 0;
        long unknown = 0;
        long conflicts = 0;
        long partlyLost = 0;
        long duplicated = 0;
        long reordered = 0;
        long fromAnOlderTerm = 0;
        for (long seed = 1; seed <= 20; seed++) {
            Run run = run(seed, false);
            acknowledged += run.history().acknowledged();
            unknown += run.history().unknown();
            conflicts += run.simulation().conflicts;
            duplicated += run.simulation().duplicated;
            reordered += run.simulation().reordered;
            fromAnOlderTerm += run.simulation().fromAnOlderTerm;
            for (Simulation.Machine machine : run.simulation().machines.values()) {
                partlyLost += machine.disk.partlyLostWrites;
            }
        }
        assertTrue(acknowledged > 5_000, "acknowledged commands: " + acknowledged);
        assertTrue(unknown > 50, "commands with unknown outcome: " + unknown);
        assertTrue(conflicts > 10, "replaced entries: " + conflicts);
        assertTrue(partlyLost > 10, "partly lost writes: " + partlyLost);
        assertTrue(duplicated > 1_000, "duplicated messages: " + duplicated);
        assertTrue(reordered > 1_000, "messages in the wrong order: " + reordered);
        assertTrue(fromAnOlderTerm > 100, "messages from an older term: " + fromAnOlderTerm);
    }
}
