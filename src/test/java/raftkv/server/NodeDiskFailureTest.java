package raftkv.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import raftkv.storage.FaultyChannel;

/** A failed write or fsync must stop the node: no reply, no retry. */
class NodeDiskFailureTest {

    @TempDir
    Path dir;

    private FaultyChannel disk;
    private final CompletableFuture<Throwable> stopped = new CompletableFuture<>();

    @BeforeEach
    void setUp() throws Exception {
        disk = new FaultyChannel(dir.resolve("raft.log"));
    }

    private void putFails(Consumer<FaultyChannel> fault, long expectedFsyncs) throws Exception {
        Config config = new Config(1, "127.0.0.1", 0, dir);
        try (Node node = new Node(config, disk.openLog(), Duration.ofSeconds(2), stopped::complete);
                TestClient client = TestClient.connectToLeader(node.clientPort());
                TestClient other = new TestClient(node.clientPort())) {
            assertEquals("OK", client.send("PUT a 1"));
            disk.operations.clear();
            fault.accept(disk);

            client.write("PUT a 2\n");
            assertTrue(stopped.get(30, TimeUnit.SECONDS).getMessage().startsWith("simulated "));

            // The disk "works" again, but the node must not carry on.
            disk.failWrites = false;
            disk.failFsync = false;
            other.write("GET a\n");
            assertTrue(client.readReply().startsWith("ERR UNKNOWN_OUTCOME "));
            assertTrue(other.readReply().startsWith("ERR UNKNOWN_OUTCOME "));
            assertEquals(expectedFsyncs, disk.fsyncs());
            assertEquals(1, disk.operations.stream().filter(op -> op.startsWith("write")).count());
        }
    }

    @Test
    void aFailedFsyncStopsTheNodeAndIsNotRetried() throws Exception {
        putFails(disk -> disk.failFsync = true, 1);
    }

    @Test
    void aFailedWriteStopsTheNodeWithoutFsync() throws Exception {
        putFails(disk -> disk.failWrites = true, 0);
    }
}
