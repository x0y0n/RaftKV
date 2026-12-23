package raftkv.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;
import raftkv.protocol.Reply;

class ClientServerTest {

    private static final InetSocketAddress ANY_PORT = new InetSocketAddress("127.0.0.1", 0);

    private static ClientServer server(ClientServer.Handler handler, int maxConnections, Duration timeout)
            throws IOException {
        return new ClientServer(ANY_PORT, handler, maxConnections, timeout, new Log(1));
    }

    private static ClientServer server(int maxConnections) throws IOException {
        return server(
                request -> CompletableFuture.completedFuture(new Reply.Ok()), maxConnections, Duration.ofSeconds(30));
    }

    @Test
    void answersUnknownOutcomeWhenNoResultArrivesInTime() throws Exception {
        ClientServer.Handler neverAnswers = request -> new CompletableFuture<>();
        try (ClientServer server = server(neverAnswers, 10, Duration.ofMillis(50));
                TestClient client = new TestClient(server.port())) {
            assertTrue(client.send("PUT a 1").startsWith("ERR UNKNOWN_OUTCOME "));
        }
    }

    @Test
    void refusesConnectionsOverTheLimit() throws Exception {
        try (ClientServer server = server(1); TestClient first = new TestClient(server.port())) {
            assertEquals("OK", first.send("PUT a 1"));
            try (TestClient second = new TestClient(server.port())) {
                assertTrue(second.readReply().startsWith("ERR OVERLOADED "));
                assertNull(second.readReply());
            }
            assertEquals("OK", first.send("PUT a 1"), "the first connection must not be affected");
        }
    }

    @Test
    void aClosedConnectionFreesItsPlace() throws Exception {
        try (ClientServer server = server(1)) {
            try (TestClient first = new TestClient(server.port())) {
                assertEquals("OK", first.send("PUT a 1"));
            }
            // The server notices the disconnect a moment later, so try until a deadline.
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (!accepts(server.port())) {
                assertTrue(System.nanoTime() < deadline, "the place was never freed");
            }
        }
    }

    private static boolean accepts(int port) throws Exception {
        try (TestClient client = new TestClient(port)) {
            return "OK".equals(client.send("PUT a 1"));
        } catch (IOException refusedWhileWriting) {
            return false;
        }
    }

    @Test
    void closeEndsOpenConnections() throws Exception {
        ClientServer server = server(10);
        try (TestClient client = new TestClient(server.port())) {
            assertEquals("OK", client.send("PUT a 1"));
            server.close();
            assertNull(client.readReply());
        }
    }
}
