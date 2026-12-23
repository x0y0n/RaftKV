package raftkv.sim;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** Three nodes with random crashes, partitions, loss, duplication and reordering. */
class RandomElectionTest {

    private static final long FAULTY_MILLIS = 30_000;

    static LongStream seeds() {
        return Seeds.all();
    }

    static Simulation run(long seed, boolean lyingDisk) {
        Simulation simulation = new Simulation(seed, 3);
        simulation.lyingDisk = lyingDisk;
        simulation.lossRate = 0.1;
        simulation.duplicateRate = 0.1;
        simulation.maxNetworkDelay = 50;
        simulation.maxFsyncDelay = 60;
        simulation.powerLossDuringWriteRate = 0.1;
        simulation.startAll();
        simulation.scheduleRandomFaults(FAULTY_MILLIS);
        simulation.runFor(FAULTY_MILLIS);
        simulation.stopFaults();
        return simulation;
    }

    @ParameterizedTest(name = "seed {0}")
    @MethodSource("seeds")
    void atMostOneLeaderPerTermAndOneLeaderAfterHealing(long seed) {
        Simulation simulation = run(seed, false);
        boolean agreed = simulation.runUntil(
                () -> simulation.now() > FAULTY_MILLIS + 3_000 && simulation.agreedLeader() != null, 20_000);
        Seeds.check(simulation.violations.isEmpty(), "a safety rule was broken", seed, simulation);
        Seeds.check(agreed, "no leader after the network healed", seed, simulation);

        Simulation.Machine leader = simulation.agreedLeader();
        simulation.runFor(10_000);
        Seeds.check(simulation.agreedLeader() == leader, "the leader changed without a fault", seed, simulation);
        Seeds.check(simulation.violations.isEmpty(), "a safety rule was broken", seed, simulation);
    }

    /** Without this, the test above could pass because nothing interesting ever happens. */
    @Test
    void theRunsReallyContainTheInterestingCases() {
        int elections = 0;
        int lost = 0;
        int partlyLost = 0;
        for (long seed = 1; seed <= 20; seed++) {
            Simulation simulation = run(seed, false);
            elections += simulation.leadersElected();
            for (Simulation.Machine machine : simulation.machines.values()) {
                lost += machine.disk.lostWrites;
                partlyLost += machine.disk.partlyLostWrites;
            }
        }
        assertTrue(elections > 100, "leaders elected: " + elections);
        assertTrue(lost > 10, "writes lost: " + lost);
        assertTrue(partlyLost > 10, "writes lost partly: " + partlyLost);
    }
}
