package raftkv.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.io.StringReader;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import raftkv.server.Config;
import raftkv.server.Node;
import raftkv.server.TestClient;

class CliTest {

    private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    @TempDir
    Path dir;

    private Node node;

    @BeforeEach
    void start() throws Exception {
        node = new Node(new Config(1, "127.0.0.1", 0, dir));
        TestClient.connectToLeader(node.clientPort()).close();
    }

    @AfterEach
    void stop() throws Exception {
        node.close();
    }

    private int run(String input, String... args) {
        bytes.reset();
        return Cli.run(
                List.of(args),
                new BufferedReader(new StringReader(input)),
                new PrintStream(bytes, true, StandardCharsets.UTF_8),
                Duration.ofSeconds(2));
    }

    private int runOnNode(String input, String... command) {
        List<String> args = new ArrayList<>(List.of("127.0.0.1:" + node.clientPort()));
        args.addAll(List.of(command));
        return run(input, args.toArray(String[]::new));
    }

    private List<String> output() {
        return bytes.toString(StandardCharsets.UTF_8).lines().toList();
    }

    @Test
    void runsOneCommandFromTheArguments() {
        assertEquals(0, runOnNode("", "PUT", "a", "hello world"));
        assertEquals(List.of("OK"), output());
        assertEquals(0, runOnNode("", "GET", "a"));
        assertEquals(List.of("VALUE \"hello world\""), output());
    }

    @Test
    void anErrorReplyGivesANonZeroExitCode() {
        assertEquals(1, runOnNode("", "FOO"));
        assertTrue(output().get(0).startsWith("ERR BAD_REQUEST "));
    }

    @Test
    void readsCommandsFromTheInputAndSkipsEmptyLines() {
        assertEquals(0, runOnNode("PUT a 1\n\nFOO\nGET a\n"));
        assertEquals(3, output().size());
        assertEquals("OK", output().get(0));
        assertTrue(output().get(1).startsWith("ERR BAD_REQUEST "));
        assertEquals("VALUE \"1\"", output().get(2));
    }

    @Test
    void acceptsAListOfNodes() {
        assertEquals(0, run("PUT a 1\nGET a\n", "1=127.0.0.1:" + node.clientPort()));
        assertEquals(List.of("OK", "VALUE \"1\""), output());
    }

    @Test
    void reportsThatNoServerIsRunning() throws Exception {
        int freePort;
        try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            freePort = socket.getLocalPort();
        }
        assertEquals(1, run("", "127.0.0.1:" + freePort, "GET", "a"));
        assertTrue(output().get(0).startsWith("ERR NO_LEADER "), output().get(0));
    }

    @Test
    void reportsALostConnection() throws Exception {
        try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            Thread.startVirtualThread(() -> {
                try (var connection = server.accept()) {
                    // Read the request, then hang up without an answer.
                    while (connection.getInputStream().read() != '\n') {}
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            });
            assertEquals(1, run("", "127.0.0.1:" + server.getLocalPort(), "PUT", "a", "1"));
            assertTrue(output().get(0).startsWith("ERR UNKNOWN_OUTCOME "), output().get(0));
        }
    }

    @Test
    void explainsWrongArguments() {
        assertEquals(2, run(""));
        assertEquals(2, run("", "localhost"));
        assertEquals(2, run("", "localhost:abc"));
        assertEquals(2, run("", "1=localhost:7001,x"));
        assertTrue(output().get(0).startsWith("usage: "));
    }
}
