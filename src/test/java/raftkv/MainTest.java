package raftkv;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import raftkv.server.Config;
import raftkv.server.Node;
import raftkv.server.TestClient;

/** Runs the program as a separate process, because the character set depends on real pipes. */
class MainTest {

    @TempDir
    Path dir;

    @Test
    void pipedInputAndOutputAreUtf8() throws Exception {
        try (Node node = new Node(new Config(1, "127.0.0.1", 0, dir))) {
            TestClient.connectToLeader(node.clientPort()).close();
            Process cli = new ProcessBuilder(
                            Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                            "-cp", System.getProperty("java.class.path"),
                            "raftkv.Main", "cli", "127.0.0.1:" + node.clientPort())
                    .redirectErrorStream(true)
                    .start();
            try (var input = cli.getOutputStream()) {
                input.write("PUT a \"Grüße 😀\"\nGET a\n".getBytes(StandardCharsets.UTF_8));
            }
            String output = new String(cli.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            assertEquals("OK|VALUE \"Grüße 😀\"", String.join("|", output.lines().toList()));
            assertEquals(0, cli.waitFor());
        }
    }
}
