package raftkv.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
    /** The rest of the line is sent when the next request arrives on the same connection. */
    private static final String LATE = "late ";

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

        /** The commands without {@code @clientId/seq}. */
        List<String> commands() {
            return received.stream().map(line -> line.replaceFirst("^@\\S+ ", "")).toList();
        }

        private void serve(Socket connection) {
            try (connection) {
                LineReader lines = new LineReader(connection.getInputStream(), 1_000);
                String late = "";
                for (String line = lines.readLine(); line != null; line = lines.readLine()) {
                    received.add(line);
                    String answer = script.get(Math.min(received.size(), script.size()) - 1);
                    if (answer.equals(HANG_UP)) {
                        return;
                    }
                    if (answer.startsWith(LATE)) {
                        late = answer.substring(LATE.length()) + "\n";
                    } else if (!answer.equals(STAY_SILENT)) {
                        connection.getOutputStream().write((late + answer + "\n").getBytes(StandardCharsets.UTF_8));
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

    // --- definitely not accepted: look for the leader

    @Test
    void followsARedirectAndRemembersTheLeader() throws Exception {
        ScriptedServer one = node(1, "REDIRECT 3");
        ScriptedServer two = node(2, "OK");
        ScriptedServer three = node(3, "OK");
        try (KvClient client = new KvClient(nodes, Duration.ofSeconds(20))) {
            assertEquals("OK", client.execute("PUT a 1"));
            assertEquals("OK", client.execute("PUT a 2"));
        }
        assertEquals(List.of("PUT a 1"), one.commands());
        assertEquals(List.of(), two.commands());
        assertEquals(List.of("PUT a 1", "PUT a 2"), three.commands());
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

    // --- maybe executed: try again with the same id, so that the servers recognise it

    /** The first attempt goes to node 1, the next one to node 2. Both must get exactly the same line. */
    private void assertRepeatedWithTheSameId(ScriptedServer one, ScriptedServer two, String command) throws Exception {
        assertEquals("OK", execute(command, Duration.ofSeconds(3)));
        assertEquals(1, one.received.size());
        assertEquals(one.received, two.received);
        assertTrue(one.received.getFirst().matches("@[0-9a-f-]{36}/1 " + command), one.received.getFirst());
    }

    @Test
    void repeatsAWriteWithUnknownOutcome() throws Exception {
        assertRepeatedWithTheSameId(node(1, "ERR UNKNOWN_OUTCOME leadership lost"), node(2, "OK"), "PUT a 1");
    }

    @Test
    void repeatsAWriteAfterALostConnection() throws Exception {
        assertRepeatedWithTheSameId(node(1, HANG_UP), node(2, "OK"), "DELETE a");
    }

    @Test
    void repeatsAWriteWithoutAnswer() throws Exception {
        assertRepeatedWithTheSameId(node(1, STAY_SILENT), node(2, "OK"), "PUT a 1 60");
    }

    @Test
    void repeatsAReadWithoutAnId() throws Exception {
        ScriptedServer one = node(1, HANG_UP);
        ScriptedServer two = node(2, "NOT_FOUND");
        assertEquals("NOT_FOUND", execute("GET a"));
        assertEquals(List.of("GET a"), one.received);
        assertEquals(List.of("GET a"), two.received);
    }

    @Test
    void everyWriteGetsTheNextNumberAndEveryClientItsOwnId() throws Exception {
        ScriptedServer one = node(1, "OK");
        try (KvClient client = new KvClient(nodes, Duration.ofSeconds(20))) {
            client.execute("PUT a 1");
            client.execute("GET a");
            client.execute("DELETE a");
        }
        execute("PUT a 1");
        String firstId = one.received.get(0).replaceFirst("/.*", "");
        assertEquals(firstId + "/2 DELETE a", one.received.get(2));
        assertTrue(one.received.get(3).endsWith("/1 PUT a 1"));
        assertFalse(one.received.get(3).startsWith(firstId));
    }

    @Test
    void anIdFromTheUserIsKept() throws Exception {
        ScriptedServer one = node(1, "OK");
        execute("@me/7 PUT a 1");
        assertEquals(List.of("@me/7 PUT a 1"), one.received);
    }

    /** "Not executed" would be a lie, even if the last attempts did not reach any node. */
    @Test
    void saysThatTheOutcomeIsUnknownIfNoAttemptWasAnswered() throws Exception {
        node(1, HANG_UP);
        deadNode(2);
        String reply = execute("PUT a 1", Duration.ofMillis(300));
        assertTrue(reply.startsWith("ERR UNKNOWN_OUTCOME "), reply);
    }

    @Test
    void anUnknownRedirectTargetDoesNotHideAnUnknownOutcome() throws Exception {
        for (String first : List.of(HANG_UP, "ERR UNKNOWN_OUTCOME leadership lost")) {
            node(1, first, "REDIRECT 9");
            try (KvClient client = new KvClient(nodes, Duration.ofSeconds(20))) {
                String reply = client.execute("PUT a 1");
                assertTrue(reply.startsWith("ERR UNKNOWN_OUTCOME "), reply);
                assertEquals("REDIRECT 9", client.execute("PUT a 2"), "the next command was certainly not executed");
            }
        }
    }

    @Test
    void aLateReplyIsNotTakenForTheReplyToAnotherCommand() throws Exception {
        node(1, LATE + "VALUE \"a\"", "VALUE \"a\"", "VALUE \"b\"");
        try (KvClient client = new KvClient(nodes, Duration.ofSeconds(3))) {
            assertEquals("VALUE \"a\"", client.execute("GET a"));
            assertEquals("VALUE \"b\"", client.execute("GET b"));
        }
    }

    // --- other replies

    @Test
    void otherErrorsAreFinal() throws Exception {
        ScriptedServer one = node(1, "ERR SEQUENCE_REUSED other command");
        node(2, "OK");
        assertEquals("ERR SEQUENCE_REUSED other command", execute("@me/1 PUT a 1"));
        assertEquals(1, one.received.size());
    }

    /** A line feed would turn one command into two. */
    @Test
    void invalidCommandsAreNotEvenSent() throws Exception {
        ScriptedServer one = node(1, "OK");
        for (String command : List.of("FOO", "PUT a", "PUT a 1\nDELETE a", "PUT a \"\nDELETE a\n\"")) {
            assertTrue(execute(command).startsWith("ERR BAD_REQUEST "), command);
        }
        assertEquals(List.of(), one.received);
    }
}
