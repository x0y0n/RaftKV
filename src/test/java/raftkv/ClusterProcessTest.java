package raftkv;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Random;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import raftkv.check.LinearizabilityChecker;
import raftkv.check.Operation;
import raftkv.client.KvClient;
import raftkv.kv.KvStateMachine;
import raftkv.protocol.Address;
import raftkv.raft.LogEntry;
import raftkv.raft.RaftNode;
import raftkv.server.TestClient;
import raftkv.server.TestPorts;
import raftkv.storage.LogFile;

/** Three nodes as real processes with real sockets and files. The leader is killed while clients are writing. */
class ClusterProcessTest {

    private static final int WRITERS = 4;
    private static final int MAX_ENTRIES = 1_000_000; // nothing may be evicted, that would look like a lost write
    private static final Pattern STATUS = Pattern.compile(
            "role=(\\w+) term=(\\d+) leader=(\\w+) keys=(\\d+) .*last_index=(\\d+) commit_index=(\\d+) applied_index=(\\d+)");

    private record Status(String role, long term, String leader, long keys, long last, long committed, long applied) {}

    @TempDir
    Path dir;

    private final SortedMap<Integer, Address> peerAddresses = new TreeMap<>();
    private final SortedMap<Integer, Address> clientAddresses = new TreeMap<>();
    private final Map<Integer, Process> nodes = new TreeMap<>();
    /** For a JVM of the tests that exits before {@link #stopNodes}. A JVM that is killed by force runs no hooks. */
    private final Thread stopNodesAtExit = new Thread(() -> nodes.values().forEach(Process::destroyForcibly));

    private final Map<String, String> acknowledged = new ConcurrentHashMap<>();
    private final Queue<Operation> sharedKeys = new ConcurrentLinkedQueue<>();
    private volatile boolean stopWriting;

    @BeforeEach
    void startNodes() throws IOException {
        Runtime.getRuntime().addShutdownHook(stopNodesAtExit);
        TestPorts.cluster(6).forEach((i, address) ->
                (i <= 3 ? peerAddresses : clientAddresses).put((i - 1) % 3 + 1, address));
        for (int id = 1; id <= 3; id++) {
            start(id);
        }
    }

    @AfterEach
    void stopNodes() throws InterruptedException {
        nodes.values().forEach(Process::destroyForcibly);
        for (Process node : nodes.values()) {
            node.waitFor();
        }
        Runtime.getRuntime().removeShutdownHook(stopNodesAtExit);
    }

    private void start(int id) throws IOException {
        List<String> cluster = new ArrayList<>();
        peerAddresses.forEach((peer, address) -> cluster.add(peer + "=" + address.host() + ":" + address.port()));
        nodes.put(id, new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-Xmx128m",
                "-cp", System.getProperty("java.class.path"), "raftkv.Main", "server",
                "--id", String.valueOf(id),
                "--client-port", String.valueOf(clientAddresses.get(id).port()),
                "--data-dir", dataDir(id).toString(),
                "--nodes", String.join(",", cluster),
                "--max-entries", String.valueOf(MAX_ENTRIES))
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(logFile(id).toFile()))
                .start());
    }

    private Path dataDir(int id) {
        return dir.resolve("node" + id);
    }

    private Path logFile(int id) {
        return dir.resolve("node" + id + ".log");
    }

    private void kill(int id) throws InterruptedException {
        nodes.get(id).destroyForcibly().waitFor();
    }

    // --- waiting for conditions

    private void await(String what, BooleanSupplier condition) throws Exception {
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
    private Status status(int id) {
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

    private int awaitLeader() throws Exception {
        int[] leader = {0};
        await("a leader", () -> (leader[0] = leader()) != 0);
        return leader[0];
    }

    private void awaitMoreWrites() throws Exception {
        int target = acknowledged.size() + 200;
        await("200 more acknowledged writes", () -> acknowledged.size() >= target);
    }

    /** All nodes know the same leader and have executed the whole log. */
    private boolean converged() {
        List<Status> all = List.of(1, 2, 3).stream().map(this::status).toList();
        Status first = all.get(0);
        return all.stream().allMatch(status -> status != null
                && status.term() == first.term() && status.leader().equals(first.leader())
                && status.keys() == first.keys() && status.last() == first.last()
                && status.committed() == status.last() && status.applied() == status.last());
    }

    // --- clients

    /** Alternates between a write to a new key and a command on one of two keys that all writers share. */
    private Void write(int writer) throws InterruptedException {
        Random random = new Random(writer);
        try (KvClient client = new KvClient(clientAddresses, Duration.ofSeconds(20))) {
            for (int i = 0; !stopWriting; i++) {
                String key = "w" + writer + "-" + i;
                String reply = client.execute("PUT " + key + " " + i);
                if (reply.equals("OK")) {
                    acknowledged.put(key, "VALUE \"" + i + "\"");
                } else {
                    assertTrue(reply.startsWith("ERR UNKNOWN_OUTCOME ") || reply.startsWith("ERR NO_LEADER "), reply);
                }
                String shared = "shared" + random.nextInt(2);
                String command = switch (random.nextInt(5)) {
                    case 0, 1 -> "PUT " + shared + " " + key;
                    case 2 -> "DELETE " + shared;
                    default -> "GET " + shared;
                };
                long start = System.nanoTime();
                reply = client.execute(command);
                sharedKeys.add(new Operation(command, start, System.nanoTime(), reply));
            }
        }
        return null;
    }

    // --- the test

    @Test
    @Timeout(180)
    void nothingAcknowledgedIsLostWhenTheLeaderIsKilledDuringWrites() throws Exception {
        int oldLeader = awaitLeader();
        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<Void>> writers = new ArrayList<>();
            for (int i = 0; i < WRITERS; i++) {
                int writer = i;
                writers.add(threads.submit(() -> write(writer)));
            }
            try {
                awaitMoreWrites();
                kill(oldLeader);
                awaitMoreWrites(); // the other two carry on
                assertNotEquals(oldLeader, awaitLeader());
                start(oldLeader); // while the clients are still writing
                await("the old leader is back", () -> status(oldLeader) != null);
                awaitMoreWrites();
            } finally {
                stopWriting = true;
            }
            for (Future<Void> writer : writers) {
                writer.get();
            }
        }

        try (KvClient client = new KvClient(clientAddresses, Duration.ofSeconds(20))) {
            for (Map.Entry<String, String> write : acknowledged.entrySet()) {
                assertEquals(write.getValue(), client.execute("GET " + write.getKey()), write.getKey());
            }
        }
        assertNull(LinearizabilityChecker.findProblem(List.copyOf(sharedKeys)));
        await("all nodes are equal", this::converged);
        assertSameLogAndState(status(1).applied());
    }

    /** Stops the nodes and reads their files. The state follows from the log, so it is calculated from each file again. */
    private void assertSameLogAndState(long entries) throws Exception {
        List<LogEntry> firstLog = null;
        KvStateMachine.Snapshot firstState = null;
        for (int id = 1; id <= 3; id++) {
            kill(id);
        }
        for (int id = 1; id <= 3; id++) {
            List<LogEntry> log;
            try (LogFile file = LogFile.open(dataDir(id))) {
                log = file.recovered().entries().subList(0, (int) entries);
            }
            KvStateMachine store = new KvStateMachine(MAX_ENTRIES);
            for (LogEntry entry : log) {
                if (!entry.command().equals(RaftNode.NO_OP)) {
                    store.apply(entry.command(), entry.timestamp());
                }
            }
            if (id == 1) {
                firstLog = log;
                firstState = store.snapshot();
            }
            assertTrue(firstLog.equals(log), "the log of node " + id + " is different");
            assertTrue(firstState.equals(store.snapshot()), "the state of node " + id + " is different");
        }
        assertTrue(firstState.entries().size() >= acknowledged.size());
    }
}
