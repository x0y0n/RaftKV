package raftkv;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import raftkv.check.LinearizabilityChecker;
import raftkv.check.Operation;
import raftkv.client.KvClient;
import raftkv.kv.KvStateMachine;
import raftkv.local.LocalCluster;
import raftkv.raft.LogEntry;
import raftkv.raft.RaftNode;
import raftkv.storage.LogFile;

/** Three nodes as real processes with real sockets and files. The leader is killed while clients are writing. */
class ClusterProcessTest {

    private static final int WRITERS = 4;
    private static final int MAX_ENTRIES = 1_000_000; // nothing may be evicted, that would look like a lost write
    private LocalCluster cluster;
    private final Map<String, String> acknowledged = new ConcurrentHashMap<>();
    private final Queue<Operation> sharedKeys = new ConcurrentLinkedQueue<>();
    private volatile boolean stopWriting;

    @BeforeEach
    void startNodes() throws IOException {
        cluster = new LocalCluster(MAX_ENTRIES, 128);
    }

    @AfterEach
    void stopNodes() throws Exception {
        cluster.close();
    }

    private void awaitMoreWrites() throws Exception {
        int target = acknowledged.size() + 200;
        cluster.await("200 more acknowledged writes", () -> acknowledged.size() >= target);
    }

    // --- clients

    /** Alternates between a write to a new key and a command on one of two keys that all writers share. */
    private Void write(int writer) throws InterruptedException {
        Random random = new Random(writer);
        try (KvClient client = new KvClient(cluster.clientAddresses(), Duration.ofSeconds(20))) {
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
        int oldLeader = cluster.awaitLeader();
        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<Void>> writers = new ArrayList<>();
            for (int i = 0; i < WRITERS; i++) {
                int writer = i;
                writers.add(threads.submit(() -> write(writer)));
            }
            try {
                awaitMoreWrites();
                cluster.kill(oldLeader);
                awaitMoreWrites(); // the other two carry on
                assertNotEquals(oldLeader, cluster.awaitLeader());
                cluster.start(oldLeader); // while the clients are still writing
                cluster.await("the old leader is back", () -> cluster.status(oldLeader) != null);
                awaitMoreWrites();
            } finally {
                stopWriting = true;
            }
            for (Future<Void> writer : writers) {
                writer.get();
            }
        }

        try (KvClient client = new KvClient(cluster.clientAddresses(), Duration.ofSeconds(20))) {
            for (Map.Entry<String, String> write : acknowledged.entrySet()) {
                assertEquals(write.getValue(), client.execute("GET " + write.getKey()), write.getKey());
            }
        }
        assertNull(LinearizabilityChecker.findProblem(List.copyOf(sharedKeys)));
        cluster.awaitConverged();
        assertSameLogAndState(cluster.status(1).applied());
    }

    /** Stops the nodes and reads their files. The state follows from the log, so it is calculated from each file again. */
    private void assertSameLogAndState(long entries) throws Exception {
        List<LogEntry> firstLog = null;
        KvStateMachine.Snapshot firstState = null;
        for (int id = 1; id <= 3; id++) {
            cluster.kill(id);
        }
        for (int id = 1; id <= 3; id++) {
            List<LogEntry> log;
            try (LogFile file = LogFile.open(cluster.dataDir(id))) {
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
