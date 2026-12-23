package raftkv.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import raftkv.client.KvClient;
import raftkv.protocol.Address;

/** Three complete nodes with real sockets, threads and files. */
class ClusterTest {

    private static final Pattern STATUS = Pattern.compile("role=(\\w+) term=(\\d+) leader=(\\w+) ");

    private record View(String role, long term, String leader) {}

    @TempDir
    Path dir;

    private final SortedMap<Integer, Address> addresses = TestPorts.cluster(3);
    private final Map<Integer, Node> nodes = new TreeMap<>();
    /** Also contains nodes that are down, like the list of a real client. */
    private final SortedMap<Integer, Address> clientAddresses = new TreeMap<>();

    @BeforeEach
    void startAll() throws Exception {
        for (int id = 1; id <= 3; id++) {
            start(id);
        }
    }

    private void start(int id) throws Exception {
        nodes.put(id, new Node(new Config(id, "127.0.0.1", 0, dir.resolve("node" + id), addresses, 200)));
        clientAddresses.put(id, new Address("127.0.0.1", nodes.get(id).clientPort()));
    }

    @AfterEach
    void stopAll() throws Exception {
        for (Node node : nodes.values()) {
            node.close();
        }
    }

    private View view(int id) throws Exception {
        try (TestClient client = new TestClient(nodes.get(id).clientPort())) {
            Matcher status = STATUS.matcher(client.send("STATUS"));
            assertTrue(status.find());
            return new View(status.group(1), Long.parseLong(status.group(2)), status.group(3));
        }
    }

    /** Waits until all running nodes name the same leader in the same term. */
    private int awaitLeader() throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(40);
        while (true) {
            Map<Integer, View> views = new TreeMap<>();
            for (int id : nodes.keySet()) {
                views.put(id, view(id));
            }
            long leaders = views.values().stream().filter(view -> view.role().equals("LEADER")).count();
            boolean agreed = views.values().stream().map(view -> view.term() + view.leader()).distinct().count() == 1;
            if (leaders == 1 && agreed) {
                return Integer.parseInt(views.values().iterator().next().leader());
            }
            assertTrue(System.nanoTime() < deadline, "no agreement: " + views);
        }
    }

    @Test
    void electsALeaderReplacesItAndTakesItBackAsAFollower() throws Exception {
        int first = awaitLeader();
        long firstTerm = view(first).term();
        nodes.remove(first).close();

        int second = awaitLeader();
        long secondTerm = view(second).term();
        assertTrue(secondTerm > firstTerm);

        start(first);
        int third = awaitLeader();
        assertTrue(view(first).term() >= secondTerm);
        for (int id : nodes.keySet()) {
            try (TestClient client = new TestClient(nodes.get(id).clientPort())) {
                assertEquals(id == third ? "NOT_FOUND" : "REDIRECT " + third, client.send("GET a"));
            }
        }
    }

    private KvClient client() {
        return new KvClient(clientAddresses, Duration.ofSeconds(30));
    }

    @Test
    void dataSurvivesTheLossOfTheLeaderAndReachesARestartedNode() throws Exception {
        try (KvClient client = client()) {
            for (int i = 0; i < 100; i++) {
                assertEquals("OK", client.execute("PUT key" + i + " " + i));
            }
        }
        int first = awaitLeader();
        nodes.remove(first).close();
        try (KvClient client = client()) {
            for (int i = 0; i < 100; i++) {
                assertEquals("VALUE \"" + i + "\"", client.execute("GET key" + i));
            }
            assertEquals("OK", client.execute("PUT new value"));
        }
        // The returned node and one other must be able to work alone, so the returned node must have caught up.
        start(first);
        nodes.remove(awaitLeader()).close();
        try (KvClient client = client()) {
            assertEquals("VALUE \"value\"", client.execute("GET new"));
            assertEquals("VALUE \"99\"", client.execute("GET key99"));
        }
    }
}
