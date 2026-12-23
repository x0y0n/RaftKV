package raftkv.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import raftkv.protocol.Address;

class ConfigTest {

    private static Config parse(String args) {
        return Config.parse(args.isEmpty() ? List.of() : List.of(args.split(" ")));
    }

    @Test
    void parsesAllOptions() {
        assertEquals(new Config(2, "0.0.0.0", 7002, Path.of("some/dir")),
                parse("--id 2 --client-port 7002 --host 0.0.0.0 --data-dir some/dir"));
    }

    @Test
    void isOnlyReachableLocallyByDefault() {
        assertEquals("127.0.0.1", parse("--id 1 --client-port 7001").host());
    }

    @Test
    void everyNodeHasItsOwnDataDirectoryByDefault() {
        assertEquals(Path.of("data", "node-3"), parse("--id 3 --client-port 7003").dataDir());
    }

    @Test
    void withoutOtherNodesItIsAClusterOfOne() {
        assertEquals(List.of(4), parse("--id 4 --client-port 7001").cluster());
    }

    @Test
    void parsesTheMaximumNumberOfEntries() {
        assertEquals(10_000, parse("--id 1 --client-port 7001").maxEntries());
        assertEquals(5, parse("--id 1 --client-port 7001 --max-entries 5").maxEntries());
    }

    @Test
    void parsesTheOtherNodes() {
        Config config = parse("--id 2 --client-port 7002 --nodes 1=a:8001,2=b:8002,3=c:8003");
        assertEquals(List.of(1, 2, 3), config.cluster());
        assertEquals(new Address("b", 8002), config.nodes().get(2));
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "", "--id 1", "--client-port 7001",
        "--id", "--id 1 --client-port",
        "--id 0 --client-port 7001", "--id x --client-port 7001",
        "--id 1 --client-port 65536", "--id 1 --client-port -1",
        "--id 1 --client-port 7001 --unknown 5", "id 1 --client-port 7001",
        "--id 1 --id 2 --client-port 7001",
        "--id 1 --client-port 7001 --max-entries 0", "--id 1 --client-port 7001 --max-entries x",
        "--id 4 --client-port 7001 --nodes 1=a:8001,2=b:8002", "--id 1 --client-port 7001 --nodes x",
    })
    void rejectsInvalidOptions(String args) {
        assertThrows(IllegalArgumentException.class, () -> parse(args));
    }
}
