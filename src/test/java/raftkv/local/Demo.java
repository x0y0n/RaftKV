package raftkv.local;

import java.time.Duration;
import raftkv.client.KvClient;

/** Shows that the cluster loses nothing when its leader is killed: {@code ./gradlew -q demo}. */
final class Demo {

    private static final int KEYS = 1_000;

    private Demo() {}

    public static void main(String[] args) throws Exception {
        System.out.println("Starting three nodes as separate Java processes ...");
        try (LocalCluster cluster = new LocalCluster(10_000, 128);
                KvClient client = new KvClient(cluster.clientAddresses(), Duration.ofSeconds(10))) {
            int oldLeader = cluster.awaitLeader();
            print(cluster);

            for (int i = 0; i < KEYS; i++) {
                expect("OK", client.execute("PUT key" + i + " value" + i));
            }
            System.out.println("\nWrote " + KEYS + " keys. Each one was acknowledged with OK.");

            long start = System.nanoTime();
            cluster.kill(oldLeader);
            System.out.println("\nKilled the leader, node " + oldLeader + ".");
            expect("OK", client.execute("PUT after-the-crash works"));
            long millis = (System.nanoTime() - start) / 1_000_000;
            System.out.println("Node " + cluster.awaitLeader() + " is the new leader. The next write was acknowledged "
                    + millis + " ms after the kill.");
            print(cluster);

            for (int i = 0; i < KEYS; i++) {
                expect("VALUE \"value" + i + "\"", client.execute("GET key" + i));
            }
            System.out.println("\nRead all " + KEYS + " keys from the new leader. Every value is correct.");
        }
    }

    private static void print(LocalCluster cluster) {
        for (int id = 1; id <= 3; id++) {
            LocalCluster.Status status = cluster.status(id);
            System.out.println("  node " + id + ": "
                    + (status == null ? "down" : status.role() + " in term " + status.term()));
        }
    }

    private static void expect(String expected, String actual) {
        if (!expected.equals(actual)) {
            throw new IllegalStateException("expected " + expected + ", got " + actual);
        }
    }
}
