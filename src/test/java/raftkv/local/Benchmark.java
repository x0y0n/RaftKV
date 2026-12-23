package raftkv.local;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.ToDoubleFunction;
import java.util.stream.LongStream;
import raftkv.client.KvClient;

/**
 * Measures throughput, latency and failover time: {@code ./gradlew -q benchmark}. Three nodes and all clients share
 * this computer, so they also compete for its processor and disk.
 *
 * <p>Every client sends its next command when the last one is answered. Each round uses a new cluster, because the log
 * only grows. All runs are printed, and the summary shows the median and the range of all of them.
 */
final class Benchmark {

    private static final int ROUNDS = 5;
    private static final int WARM_UP_SECONDS = 10;
    private static final int MEASURE_SECONDS = 4;
    private static final int FAILOVERS = 20;
    private static final int KEYS = 10_000;
    private static final int HEAP_MEGABYTES = 512;
    private static final String VALUE = "v".repeat(100);
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    private record Load(String command, int clients) implements Comparable<Load> {
        @Override
        public int compareTo(Load other) {
            int byCommand = other.command.compareTo(command); // PUT before GET
            return byCommand != 0 ? byCommand : Integer.compare(clients, other.clients);
        }
    }

    private record Result(double perSecond, double p50Millis, double p99Millis) {}

    private Benchmark() {}

    public static void main(String[] args) throws Exception {
        Locale.setDefault(Locale.ROOT); // the same number format on every computer
        System.out.printf("%s %s, %d logical processors, Java %s%n", System.getProperty("os.name"),
                System.getProperty("os.version"), Runtime.getRuntime().availableProcessors(), Runtime.version());
        System.out.printf("%d rounds, each with a new cluster, %d s warm-up and %d s per run. %d keys, values of %d bytes.%n%n",
                ROUNDS, WARM_UP_SECONDS, MEASURE_SECONDS, KEYS, VALUE.length());

        Map<Load, List<Result>> results = new TreeMap<>();
        for (int round = 1; round <= ROUNDS; round++) {
            measureRound(round, results);
        }
        System.out.println("\n| Command | Clients | Commands/s | p50 ms | p99 ms |\n|---|---|---|---|---|");
        results.forEach((load, runs) -> System.out.printf("| %s | %d | %s | %s | %s |%n", load.command(), load.clients(),
                summary("%.0f", runs, Result::perSecond), summary("%.2f", runs, Result::p50Millis),
                summary("%.2f", runs, Result::p99Millis)));

        measureFailover();
    }

    private static void measureRound(int round, Map<Load, List<Result>> results) throws Exception {
        List<Load> loads = new ArrayList<>();
        for (int clients : List.of(1, 16, 64)) {
            loads.add(new Load("PUT", clients));
            loads.add(new Load("GET", clients));
        }
        Collections.shuffle(loads, new Random(round)); // no load always gets the shortest log or the coolest processor
        try (LocalCluster cluster = new LocalCluster(2 * KEYS, HEAP_MEGABYTES)) {
            int leader = cluster.awaitLeader();
            long term = cluster.status(leader).term();
            writeAllKeys(cluster);
            run(cluster, new Load("PUT", 64), WARM_UP_SECONDS / 2);
            run(cluster, new Load("GET", 64), WARM_UP_SECONDS / 2);
            for (Load load : loads) {
                Result result = run(cluster, load, MEASURE_SECONDS);
                results.computeIfAbsent(load, l -> new ArrayList<>()).add(result);
                System.out.printf("round %d: %s, %2d clients: %6.0f/s, p50 %6.2f ms, p99 %6.2f ms%n", round,
                        load.command(), load.clients(), result.perSecond(), result.p50Millis(), result.p99Millis());
            }
            long lastTerm = cluster.status(cluster.awaitLeader()).term();
            if (lastTerm != term) {
                System.out.printf("round %d: %d election(s) during the measurement%n", round, lastTerm - term);
            }
        }
    }

    private static void writeAllKeys(LocalCluster cluster) throws Exception {
        inParallel(64, client -> {
            try (KvClient connection = new KvClient(cluster.clientAddresses(), TIMEOUT)) {
                for (int key = client; key < KEYS; key += 64) {
                    execute(connection, "PUT", key);
                }
            }
            return new long[0];
        });
    }

    private static Result run(LocalCluster cluster, Load load, int seconds) throws Exception {
        long start = System.nanoTime();
        long end = start + seconds * 1_000_000_000L;
        long[] nanos = inParallel(load.clients(), client -> {
            Random random = new Random(client);
            LongStream.Builder times = LongStream.builder();
            try (KvClient connection = new KvClient(cluster.clientAddresses(), TIMEOUT)) {
                execute(connection, load.command(), 0); // finds the leader, not measured
                for (long before = System.nanoTime(); before < end; before = System.nanoTime()) {
                    execute(connection, load.command(), random.nextInt(KEYS));
                    times.add(System.nanoTime() - before);
                }
            }
            return times.build().toArray();
        });
        double elapsedSeconds = (System.nanoTime() - start) / 1e9;
        Arrays.sort(nanos);
        return new Result(nanos.length / elapsedSeconds, percentile(nanos, 0.50), percentile(nanos, 0.99));
    }

    /** A wrong or failed reply ends the benchmark, so it can never count as a fast one. */
    private static void execute(KvClient client, String command, int key) throws InterruptedException {
        String line = command + " key" + key;
        String reply = client.execute(command.equals("PUT") ? line + " " + VALUE : line);
        if (!reply.equals(command.equals("PUT") ? "OK" : "VALUE \"" + VALUE + "\"")) {
            throw new IllegalStateException(line + ": " + reply);
        }
    }

    private interface Client {
        long[] run(int number) throws Exception;
    }

    private static long[] inParallel(int clients, Client client) throws Exception {
        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<long[]>> running = new ArrayList<>();
            for (int i = 0; i < clients; i++) {
                int number = i;
                running.add(threads.submit(() -> client.run(number)));
            }
            LongStream all = LongStream.empty();
            for (Future<long[]> one : running) {
                all = LongStream.concat(all, LongStream.of(one.get()));
            }
            return all.toArray();
        }
    }

    private static double percentile(long[] sortedNanos, double share) {
        return sortedNanos[(int) Math.ceil(share * sortedNanos.length) - 1] / 1e6;
    }

    /** Median, then the lowest and the highest value of all runs. */
    private static String summary(String format, List<Result> runs, ToDoubleFunction<Result> field) {
        double[] values = runs.stream().mapToDouble(field).sorted().toArray();
        return String.format(format + " (" + format + " to " + format + ")",
                median(values), values[0], values[values.length - 1]);
    }

    private static double median(double[] sorted) {
        return (sorted[(sorted.length - 1) / 2] + sorted[sorted.length / 2]) / 2;
    }

    /** From the kill until the next write of a waiting client is acknowledged. */
    private static void measureFailover() throws Exception {
        List<Long> millis = new ArrayList<>();
        try (LocalCluster cluster = new LocalCluster(2 * KEYS, HEAP_MEGABYTES);
                KvClient client = new KvClient(cluster.clientAddresses(), TIMEOUT)) {
            for (int i = 0; i < FAILOVERS; i++) {
                cluster.awaitConverged();
                int leader = cluster.awaitLeader();
                execute(client, "PUT", i);
                long start = System.nanoTime();
                cluster.kill(leader);
                execute(client, "PUT", i);
                millis.add((System.nanoTime() - start) / 1_000_000);
                cluster.start(leader);
            }
        }
        System.out.println("\nfailover, all " + FAILOVERS + " runs in ms: " + millis);
        double[] sorted = millis.stream().mapToDouble(Long::doubleValue).sorted().toArray();
        System.out.printf("failover: median %.0f ms, lowest %.0f ms, highest %.0f ms%n",
                median(sorted), sorted[0], sorted[FAILOVERS - 1]);
    }
}
