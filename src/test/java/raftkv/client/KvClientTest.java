package raftkv.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import raftkv.protocol.Address;
import raftkv.protocol.LineReader;

/** The client talks to servers that follow a script, so the test knows exactly what each of them received. */
class KvClientTest {

    private static final String HANG_UP = "hang up";
    private static final String STAY_SILENT = "stay silent";

    /** Answers the requests with the lines of its script. The last line is repeated. */
    private static final class ScriptedServer {
        final ServerSocket socket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        final List<String> received = new CopyOnWriteArrayList<>();
        private final List<String> script;

        ScriptedServer(String... script) throws IOException {
            this.script = List.of(script);
            Thread.startVirtualThread(() -> {
                while (!socket.isClosed()) {
                    try {
                        Socket connection = socket.accept();
                        Thread.startVirtualThread(() -> serve(connection));
                    } catch (IOException closed) {
                        return;
                    }
                }
            });
        }

        private void serve(Socket connection) {
            try (connection) {
                LineReader lines = new LineReader(connection.getInputStream(), 1_000);
                for (String line = lines.readLine(); line != null; line = lines.readLine()) {
                    received.add(line);
                    String answer = script.get(Math.min(received.size(), script.size()) - 1);
                    if (answer.equals(HANG_UP)) {
                        return;
                    }
                    if (!answer.equals(STAY_SILENT)) {
                        connection.getOutputStream().write((answer + "\n").getBytes(StandardCharsets.UTF_8));
                    }
                }
            } catch (Exception disconnected) {
                // The client may leave at any time.
            }
        }
    }

    private final List<ScriptedServer> servers = new ArrayList<>();
    private final TreeMap<Integer, Address> nodes = new TreeMap<>();

    private ScriptedServer node(int id, String... script) throws IOException {
        ScriptedServer server = new ScriptedServer(script);
        servers.add(server);
        nodes.put(id, new Address("127.0.0.1", server.socket.getLocalPort()));
        return server;
    }

    private void deadNode(int id) throws IOException {
        node(id, "OK").socket.close();
    }

    @AfterEach
    void closeAll() throws IOException {
        for (ScriptedServer server : servers) {
            server.socket.close();
        }
    }

    private String execute(String command) throws Exception {
        return execute(command, Duration.ofSeconds(20));
    }

    private String execute(String command, Duration timeout) throws Exception {
        try (KvClient client = new KvClient(nodes, timeout)) {
            return client.execute(command);
        }
    }

    // --- definitely not accepted: try again

    @Test
    void followsARedirectAndRemembersTheLeader() throws Exception {
        ScriptedServer one = node(1, "REDIRECT 3");
        ScriptedServer two = node(2, "OK");
        ScriptedServer three = node(3, "OK");
        try (KvClient client = new KvClient(nodes, Duration.ofSeconds(20))) {
            assertEquals("OK", client.execute("PUT a 1"));
            assertEquals("OK", client.execute("PUT a 2"));
        }
        assertEquals(List.of("PUT a 1"), one.received);
        assertEquals(List.of(), two.received);
        assertEquals(List.of("PUT a 1", "PUT a 2"), three.received);
    }

    @Test
    void triesTheNextNodeIfThereIsNoLeaderOrNoServer() throws Exception {
        deadNode(1);
        ScriptedServer two = node(2, "ERR NO_LEADER try again");
        ScriptedServer three = node(3, "ERR OVERLOADED too many commands are waiting", "OK");
        assertEquals("OK", execute("PUT a 1"));
        assertEquals(1, two.received.size());
        assertEquals(2, three.received.size());
    }

    @Test
    void givesUpAfterTheTimeoutAndSaysThatNothingWasExecuted() throws Exception {
        deadNode(1);
        node(2, "REDIRECT 1");
        String reply = execute("PUT a 1", Duration.ofMillis(300));
        assertTrue(reply.startsWith("ERR NO_LEADER "), reply);
    }

    @Test
    void anUnknownRedirectTargetIsShownToTheUser() throws Exception {
        node(1, "REDIRECT 9");
        assertEquals("REDIRECT 9", execute("PUT a 1"));
    }

    // --- maybe executed: never try again

    @Test
    void neverRepeatsACommandWithUnknownOutcome() throws Exception {
        ScriptedServer one = node(1, "ERR UNKNOWN_OUTCOME leadership lost", "OK");
        ScriptedServer two = node(2, "OK");
        assertEquals("ERR UNKNOWN_OUTCOME leadership lost", execute("PUT a 1"));
        assertEquals(List.of("PUT a 1"), one.received);
        assertEquals(List.of(), two.received);
    }

    @Test
    void neverRepeatsACommandAfterALostConnection() throws Exception {
        ScriptedServer one = node(1, HANG_UP, "OK");
        ScriptedServer two = node(2, "OK");
        for (String command : List.of("PUT a 1", "DELETE a", "GET a")) {
            one.received.clear();
            String reply = execute(command);
            assertTrue(reply.startsWith("ERR UNKNOWN_OUTCOME "), reply);
            assertEquals(List.of(command), one.received);
        }
        assertEquals(List.of(), two.received);
    }

    @Test
    void neverRepeatsACommandWithoutAnswer() throws Exception {
        ScriptedServer one = node(1, STAY_SILENT);
        ScriptedServer two = node(2, "OK");
        String reply = execute("PUT a 1", Duration.ofMillis(300));
        assertTrue(reply.startsWith("ERR UNKNOWN_OUTCOME "), reply);
        assertEquals(List.of("PUT a 1"), one.received);
        assertEquals(List.of(), two.received);
    }

    @Test
    void theNextCommandWorksAfterALostConnection() throws Exception {
        ScriptedServer one = node(1, HANG_UP, "OK");
        try (KvClient client = new KvClient(nodes, Duration.ofSeconds(20))) {
            assertTrue(client.execute("PUT a 1").startsWith("ERR UNKNOWN_OUTCOME "));
            assertEquals("OK", client.execute("PUT a 2"));
        }
        assertEquals(List.of("PUT a 1", "PUT a 2"), one.received);
    }

    // --- other replies

    @Test
    void otherErrorsAreFinal() throws Exception {
        ScriptedServer one = node(1, "ERR BAD_REQUEST unknown command");
        node(2, "OK");
        assertEquals("ERR BAD_REQUEST unknown command", execute("FOO"));
        assertEquals(1, one.received.size());
    }
}
