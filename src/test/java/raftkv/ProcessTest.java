package raftkv;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import raftkv.server.TestClient;

/** Starts nodes as separate processes, because only a process can really be killed. */
class ProcessTest {

    private static final Pattern PORT = Pattern.compile("event=node_started .*client_port=(\\d+)");

    @TempDir
    Path dir;

    private final List<Process> processes = new ArrayList<>();

    @AfterEach
    void stopProcesses() throws Exception {
        for (Process process : processes) {
            process.destroyForcibly().waitFor();
        }
    }

    private Process start(String mainClass, String... args) throws IOException {
        List<String> command = new ArrayList<>(List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", System.getProperty("java.class.path"), mainClass));
        command.addAll(List.of(args));
        Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
        processes.add(process);
        return process;
    }

    private Process startServer() throws IOException {
        return start("raftkv.Main", "server", "--id", "1", "--client-port", "0", "--data-dir", dir.toString());
    }

    private static int waitForPort(Process server) throws IOException {
        BufferedReader output = server.inputReader(StandardCharsets.UTF_8);
        StringBuilder seen = new StringBuilder();
        for (String line = output.readLine(); line != null; line = output.readLine()) {
            Matcher matcher = PORT.matcher(line);
            if (matcher.find()) {
                return Integer.parseInt(matcher.group(1));
            }
            seen.append(line).append('\n');
        }
        throw new AssertionError("server ended before it was ready:\n" + seen);
    }

    /**
     * Shows that a reply is sent only after the data has left the process, and that a restart reads it back. It does
     * NOT show that fsync works: the cache of the operating system survives the kill. That is tested with the
     * simulated disk in {@code raftkv.sim.AcknowledgedWriteTest}.
     */
    @Test
    void everyAcknowledgedWriteSurvivesAKillDuringWrites() throws Exception {
        int clients = 4;
        Process server = startServer();
        int port = waitForPort(server);
        TestClient.connectToLeader(port).close();
        Map<String, String> acknowledged = new ConcurrentHashMap<>();
        CountDownLatch enoughWrites = new CountDownLatch(100);
        List<Thread> writers = new ArrayList<>();
        for (int c = 0; c < clients; c++) {
            String prefix = "key" + c + "-";
            writers.add(Thread.startVirtualThread(() -> {
                try (TestClient client = new TestClient(port)) {
                    for (int i = 0; "OK".equals(client.send("PUT " + prefix + i + " " + i)); i++) {
                        acknowledged.put(prefix + i, "VALUE \"" + i + "\"");
                        enoughWrites.countDown();
                    }
                } catch (Exception connectionLost) {
                    // Expected: the server is killed while this client is writing.
                }
            }));
        }
        assertTrue(enoughWrites.await(50, TimeUnit.SECONDS));
        server.destroyForcibly().waitFor();
        for (Thread writer : writers) {
            writer.join();
        }

        try (TestClient client = TestClient.connectToLeader(waitForPort(startServer()))) {
            for (Map.Entry<String, String> write : acknowledged.entrySet()) {
                assertEquals(write.getValue(), client.send("GET " + write.getKey()), write.getKey());
            }
        }
    }

    @Test
    void aFailedFsyncEndsTheProcessWithAnErrorCode() throws Exception {
        Process server = start("raftkv.FailingDiskMain", dir.toString());
        int port = waitForPort(server);
        BufferedReader output = server.inputReader(StandardCharsets.UTF_8);
        for (String line = output.readLine(); !"fsync fails from now on".equals(line); line = output.readLine()) {
            assertNotNull(line);
        }
        try (TestClient client = new TestClient(port)) {
            assertNull(replyOrNull(client, "PUT a 1"));
        }
        assertTrue(server.waitFor(30, TimeUnit.SECONDS));
        assertNotEquals(0, server.exitValue());
        String log = server.inputReader(StandardCharsets.UTF_8).lines().toList().toString();
        assertTrue(log.contains("level=ERROR node=1 event=node_failed"), log);
        assertTrue(log.contains("simulated fsync error"), log);
    }

    /** A killed process may close the connection normally or reset it. Both mean: no reply. */
    private static String replyOrNull(TestClient client, String line) throws Exception {
        try {
            return client.send(line);
        } catch (IOException connectionReset) {
            return null;
        }
    }

    @Test
    void aDamagedLogRefusesToStart() throws Exception {
        Process server = startServer();
        try (TestClient client = TestClient.connectToLeader(waitForPort(server))) {
            client.send("PUT a 1");
            client.send("PUT a 2");
        }
        server.destroyForcibly().waitFor();
        Path file = dir.resolve("raft.log");
        byte[] bytes = Files.readAllBytes(file);
        bytes[20] ^= 1;
        Files.write(file, bytes);

        Process restarted = startServer();
        String output = new String(restarted.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(1, restarted.waitFor(), output);
        assertTrue(output.contains("damaged"), output);
        assertFalse(output.contains("node_started"), output);
    }
}
