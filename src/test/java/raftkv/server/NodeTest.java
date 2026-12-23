package raftkv.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** One complete node, used over a real socket. */
class NodeTest {

    @TempDir
    Path dir;

    private Node node;
    private TestClient client;

    @BeforeEach
    void start() throws Exception {
        node = new Node(new Config(1, "127.0.0.1", 0, dir));
        client = TestClient.connectToLeader(node.clientPort());
    }

    @AfterEach
    void stop() throws Exception {
        client.close();
        node.close();
    }

    @Test
    void putGetDelete() throws Exception {
        assertEquals("OK", client.send("PUT greeting \"hello world\""));
        assertEquals("VALUE \"hello world\"", client.send("GET greeting"));
        assertEquals("DELETED", client.send("DELETE greeting"));
        assertEquals("NOT_FOUND", client.send("GET greeting"));
        assertEquals("NOT_FOUND", client.send("DELETE greeting"));
    }

    @Test
    void dataIsSharedBetweenConnections() throws Exception {
        client.send("PUT a 1");
        try (TestClient other = new TestClient(node.clientPort())) {
            assertEquals("VALUE \"1\"", other.send("GET a"));
        }
    }

    @Test
    void statusDescribesTheNode() throws Exception {
        client.send("PUT a 1");
        client.send("GET a");
        String status = client.send("STATUS");
        assertTrue(status.matches("STATUS id=1 role=LEADER term=1 leader=1 keys=1 commands=2 last_index=3 commit_index=3"
                + " applied_index=3 evictions=0 expirations=0 elections=1 fsyncs=4 uptime_seconds=\\d+"), status);
    }

    @Test
    void dataSurvivesARestart() throws Exception {
        client.send("PUT a 1");
        client.send("PUT b \"two\\nlines\"");
        client.send("DELETE a");
        stop();
        start();
        assertEquals("NOT_FOUND", client.send("GET a"));
        assertEquals("VALUE \"two\\nlines\"", client.send("GET b"));
    }

    @Test
    void severalRequestsInOnePacketAreAnsweredInOrder() throws Exception {
        client.write("PUT a 1\nGET a\nDELETE a\nGET a\n");
        assertEquals("OK", client.readReply());
        assertEquals("VALUE \"1\"", client.readReply());
        assertEquals("DELETED", client.readReply());
        assertEquals("NOT_FOUND", client.readReply());
    }

    @Test
    void theConnectionSurvivesErrors() throws Exception {
        assertTrue(client.send("HELLO").startsWith("ERR BAD_REQUEST "));
        assertTrue(client.send("GET " + "k".repeat(257)).startsWith("ERR TOO_LARGE "));
        assertTrue(client.send("PUT a " + "v".repeat(200_000)).startsWith("ERR TOO_LARGE "));
        assertEquals("OK", client.send("PUT a 1"));
    }

    @Test
    void theLargestValueWithOnlyEscapesFitsInBothDirections() throws Exception {
        String escaped = "\\n".repeat(64 * 1024);
        assertEquals("OK", client.send("PUT a \"" + escaped + "\""));
        assertEquals("VALUE \"" + escaped + "\"", client.send("GET a"));
    }

    @Test
    void aRequestCutOffByADisconnectIsNotExecuted() throws Exception {
        try (TestClient other = new TestClient(node.clientPort())) {
            other.send("PUT a 1");
            other.write("PUT a 10");
        }
        // The cut-off line can never be executed, no matter when the server notices the disconnect.
        assertEquals("VALUE \"1\"", client.send("GET a"));
        assertTrue(client.send("STATUS").contains(" commands=2 "));
    }

    @Test
    void aRepeatedWriteIsExecutedOnlyOnce() throws Exception {
        assertEquals("OK", client.send("PUT a 1 60"));
        assertEquals("DELETED", client.send("@c/1 DELETE a"));
        assertEquals("DELETED", client.send("@c/1 DELETE a"));
        assertTrue(client.send("@c/1 DELETE b").startsWith("ERR SEQUENCE_REUSED "));
        assertEquals("OK", client.send("@c/2 PUT a 1"));
        assertTrue(client.send("@c/1 DELETE a").startsWith("ERR STALE_SEQUENCE "));
        assertEquals("VALUE \"1\"", client.send("GET a"));
    }

    @Test
    void manyClientsAtTheSameTime() throws Exception {
        int clients = 50;
        int writes = 100;
        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<Void>> results = new ArrayList<>();
            for (int c = 0; c < clients; c++) {
                String key = "key" + c;
                Callable<Void> work = () -> {
                    try (TestClient own = new TestClient(node.clientPort())) {
                        for (int i = 0; i < writes; i++) {
                            assertEquals("OK", own.send("PUT " + key + " " + i));
                            assertEquals("VALUE \"" + i + "\"", own.send("GET " + key));
                        }
                    }
                    return null;
                };
                results.add(threads.submit(work));
            }
            for (Future<Void> result : results) {
                result.get();
            }
        }
        String expected = " keys=" + clients + " commands=" + 2 * clients * writes + " ";
        assertTrue(client.send("STATUS").contains(expected));
    }
}
