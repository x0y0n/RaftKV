package raftkv.local;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import raftkv.protocol.Address;
import raftkv.server.TestClient;
import raftkv.server.TestPorts;

/** Three nodes as separate Java processes on this computer, for a test, the demo and the benchmark. */
public final class LocalCluster implements AutoCloseable {

    public record Status(
            String role, long term, String leader, long keys, long last, long committed, long applied) {}

    private static final Pattern STATUS = Pattern.compile(
            "role=(\\w+) term=(\\d+) leader=(\\w+) keys=(\\d+) .*last_index=(\\d+) commit_index=(\\d+) applied_index=(\\d+)");

    private final int maxEntries;
    private final int heapMegabytes;
    private final Path dir = Files.createTempDirectory("raftkv");
    private final SortedMap<Integer, Address> peerAddresses = new TreeMap<>();
    private final SortedMap<Integer, Address> clientAddresses = new TreeMap<>();
    private final Map<Integer, Process> nodes = new TreeMap<>();

    /** Starts all three nodes. */
    public LocalCluster(int maxEntries, int heapMegabytes) throws IOException {
        this.maxEntries = maxEntries;
        this.heapMegabytes = heapMegabytes;
        TestPorts.cluster(6).forEach((i, address) ->
                (i <= 3 ? peerAddresses : clientAddresses).put((i - 1) % 3 + 1, address));
        for (int id = 1; id <= 3; id++) {
            start(id);
        }
    }

    public void start(int id) throws IOException {
        List<String> cluster = new ArrayList<>();
        peerAddresses.forEach((peer, address) -> cluster.add(peer + "=" + address.host() + ":" + address.port()));
        nodes.put(id, new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx" + heapMegabytes + "m",
                "-cp", System.getProperty("java.class.path"), NodeProcess.class.getName(), "server",
                "--id", String.valueOf(id),
                "--client-port", String.valueOf(clientAddresses.get(id).port()),
                "--data-dir", dataDir(id).toString(),
                "--nodes", String.join(",", cluster),
                "--max-entries", String.valueOf(maxEntries))
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(logFile(id).toFile()))
                .start());
    }

    /** Ends the process at once, without any chance to clean up. */
    public void kill(int id) throws InterruptedException {
        nodes.get(id).destroyForcibly().waitFor();
    }

    public SortedMap<Integer, Address> clientAddresses() {
        return Collections.unmodifiableSortedMap(clientAddresses);
    }

    public Path dataDir(int id) {
        return dir.resolve("node" + id);
    }

    private Path logFile(int id) {
        return dir.resolve("node" + id + ".log");
    }

    public void await(String what, BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                StringBuilder logs = new StringBuilder("not reached: " + what);
                for (int id : nodes.keySet()) {
                    logs.append("\n--- node ").append(id).append('\n').append(Files.readString(logFile(id)));
                }
                throw new AssertionError(logs.toString());
            }
            Thread.sleep(20); // only the time between two checks
        }
    }

    /** Returns null if the node does not answer. */
    public Status status(int id) {
        try (TestClient client = new TestClient(clientAddresses.get(id).port())) {
            Matcher status = STATUS.matcher(client.send("STATUS"));
            return !status.find() ? null : new Status(
                    status.group(1), Long.parseLong(status.group(2)), status.group(3), Long.parseLong(status.group(4)),
                    Long.parseLong(status.group(5)), Long.parseLong(status.group(6)), Long.parseLong(status.group(7)));
        } catch (Exception notReachable) {
            return null;
        }
    }

    /** The leader with the highest term, or 0. */
    private int leader() {
        int leader = 0;
        long term = 0;
        for (int id = 1; id <= 3; id++) {
            Status status = status(id);
            if (status != null && status.role().equals("LEADER") && status.term() > term) {
                leader = id;
                term = status.term();
            }
        }
        return leader;
    }

    public int awaitLeader() throws Exception {
        int[] leader = {0};
        await("a leader", () -> (leader[0] = leader()) != 0);
        return leader[0];
    }

    /** Waits until all nodes know the same leader and have executed the whole log. */
    public void awaitConverged() throws Exception {
        await("all nodes are equal", () -> {
            List<Status> all = Stream.of(1, 2, 3).map(this::status).toList();
            Status first = all.get(0);
            return all.stream().allMatch(status -> status != null
                    && status.term() == first.term() && status.leader().equals(first.leader())
                    && status.keys() == first.keys() && status.last() == first.last()
                    && status.committed() == status.last() && status.applied() == status.last());
        });
    }

    /** Kills all nodes and deletes their files. */
    @Override
    public void close() throws IOException {
        nodes.values().forEach(Process::destroyForcibly);
        nodes.values().forEach(node -> node.onExit().join());
        try (Stream<Path> files = Files.walk(dir)) {
            files.sorted(Comparator.reverseOrder()).forEach(LocalCluster::delete);
        }
    }

    /** Windows may keep a file open for a moment after its process has ended. */
    private static void delete(Path path) {
        for (int i = 0; i < 100 && !path.toFile().delete(); i++) {
            LockSupport.parkNanos(20_000_000);
        }
    }
}
