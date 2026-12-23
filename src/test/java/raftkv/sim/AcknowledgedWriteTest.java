package raftkv.sim;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.LongStream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import raftkv.protocol.Reply;

/**
 * One node that crashes again and again while a client writes. This is the test that shows the need for fsync:
 * a power loss throws away everything that was not synced. Killing a real process does not do that.
 */
class AcknowledgedWriteTest {

    private static final long FAULTY_MILLIS = 20_000;

    record Result(Simulation simulation, int acknowledged, List<String> missing) {}

    static LongStream seeds() {
        return Seeds.all();
    }

    static Result run(long seed, boolean lyingDisk) {
        Simulation simulation = new Simulation(seed, 1);
        simulation.lyingDisk = lyingDisk;
        simulation.maxFsyncDelay = 30;
        simulation.powerLossDuringWriteRate = 0.02;
        simulation.startAll();
        simulation.scheduleRandomFaults(FAULTY_MILLIS);
        Map<String, Reply> acknowledged = new TreeMap<>();
        writeForever(simulation, acknowledged, 0);
        simulation.runFor(FAULTY_MILLIS);
        simulation.stopFaults();

        Simulation.Machine node = simulation.machines.get(1);
        simulation.runUntil(() -> node.replica != null, 5_000);
        simulation.crash(1, Simulation.Crash.POWER_LOSS);
        simulation.start(1);
        simulation.runUntil(node::isLeader, 5_000);

        List<String> missing = new ArrayList<>();
        for (Map.Entry<String, Reply> write : acknowledged.entrySet()) {
            var reply = simulation.request(1, "GET " + write.getKey());
            simulation.runUntil(reply::isDone, 5_000);
            if (!write.getValue().equals(reply.getNow(null))) {
                missing.add(write.getKey() + " -> " + reply.getNow(null));
            }
        }
        return new Result(simulation, acknowledged.size(), missing);
    }

    private static void writeForever(Simulation simulation, Map<String, Reply> acknowledged, int number) {
        simulation.schedule(1 + simulation.random.nextInt(40), () -> {
            if (simulation.now() >= FAULTY_MILLIS) {
                return;
            }
            if (simulation.machines.get(1).isLeader()) {
                String key = "key" + number;
                simulation.request(1, "PUT " + key + " " + number).thenAccept(reply -> {
                    if (reply.equals(new Reply.Ok())) {
                        acknowledged.put(key, new Reply.Value("" + number));
                    }
                });
            }
            writeForever(simulation, acknowledged, number + 1);
        });
    }

    @ParameterizedTest(name = "seed {0}")
    @MethodSource("seeds")
    void everyAcknowledgedWriteSurvivesPowerLoss(long seed) {
        Result result = run(seed, false);
        Seeds.check(result.acknowledged() > 100, "too few writes: " + result.acknowledged(), seed, result.simulation());
        Seeds.check(result.missing().isEmpty(), "lost writes: " + result.missing(), seed, result.simulation());
        Seeds.check(result.simulation().violations.isEmpty(), "a rule was broken", seed, result.simulation());
    }
}
