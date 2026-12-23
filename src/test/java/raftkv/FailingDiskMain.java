package raftkv;

import java.nio.file.Path;
import java.time.Duration;
import raftkv.server.Config;
import raftkv.server.Node;
import raftkv.storage.FaultyChannel;

/** Runs a node with the real stop handler on a disk whose fsync fails. Started by {@link ProcessTest}. */
final class FailingDiskMain {

    private FailingDiskMain() {}

    public static void main(String[] args) throws Exception {
        Path dir = Path.of(args[0]);
        FaultyChannel disk = new FaultyChannel(dir.resolve("raft.log"));
        Config config = new Config(1, "127.0.0.1", 0, dir);
        new Node(config, disk.openLog(), Duration.ofSeconds(5), Node.stopProcess(config));
        disk.failFsync = true;
    }
}
