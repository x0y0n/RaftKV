package raftkv.server;

import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import raftkv.protocol.Address;

/**
 * Settings of one node. Client port 0 means "any free port".
 *
 * @param nodes where the nodes of the cluster, including this one, talk to each other. Empty for a cluster of one.
 * @param maxEntries how many keys the store keeps, the same on all nodes
 */
public record Config(int id, String host, int clientPort, Path dataDir, SortedMap<Integer, Address> nodes,
        int maxEntries) {

    public static final String USAGE =
            "--id <number> --client-port <port> [--host <address to listen on>] [--data-dir <directory>]"
            + " [--nodes 1=<host>:<port>,2=<host>:<port>,3=<host>:<port>] [--max-entries <number>]";

    /** There is no authentication, so a node is only reachable from outside if that is configured. */
    private static final String DEFAULT_HOST = "127.0.0.1";

    private static final int DEFAULT_MAX_ENTRIES = 10_000;

    private static final Set<String> OPTIONS =
            Set.of("--id", "--client-port", "--host", "--data-dir", "--nodes", "--max-entries");

    /** A cluster of one node with the default size. */
    public Config(int id, String host, int clientPort, Path dataDir) {
        this(id, host, clientPort, dataDir, Collections.emptySortedMap(), DEFAULT_MAX_ENTRIES);
    }

    /** The ids of all nodes including this one. */
    public List<Integer> cluster() {
        return nodes.isEmpty() ? List.of(id) : List.copyOf(nodes.keySet());
    }

    /** @throws IllegalArgumentException if an option is unknown, missing, repeated or invalid */
    public static Config parse(List<String> args) {
        Map<String, String> options = new HashMap<>();
        for (int i = 0; i < args.size(); i += 2) {
            String name = args.get(i);
            if (!OPTIONS.contains(name)) {
                throw new IllegalArgumentException("unknown option " + name);
            }
            if (i + 1 == args.size()) {
                throw new IllegalArgumentException(name + " needs a value");
            }
            if (options.put(name, args.get(i + 1)) != null) {
                throw new IllegalArgumentException(name + " is given twice");
            }
        }
        options.putIfAbsent("--max-entries", String.valueOf(DEFAULT_MAX_ENTRIES));
        int id = number(options, "--id", 1, Integer.MAX_VALUE);
        SortedMap<Integer, Address> nodes = options.containsKey("--nodes")
                ? Address.parseCluster(options.get("--nodes")) : Collections.emptySortedMap();
        if (!nodes.isEmpty() && !nodes.containsKey(id)) {
            throw new IllegalArgumentException("--nodes must contain this node, id " + id);
        }
        return new Config(
                id,
                options.getOrDefault("--host", DEFAULT_HOST),
                number(options, "--client-port", 0, 65_535),
                Path.of(options.getOrDefault("--data-dir", "data/node-" + id)),
                nodes,
                number(options, "--max-entries", 1, Integer.MAX_VALUE));
    }

    private static int number(Map<String, String> options, String name, int min, int max) {
        String text = options.get(name);
        if (text == null) {
            throw new IllegalArgumentException(name + " is required");
        }
        try {
            int number = Integer.parseInt(text);
            if (number >= min && number <= max) {
                return number;
            }
        } catch (NumberFormatException notANumber) {
            // reported below like every other invalid number
        }
        throw new IllegalArgumentException(name + " must be a number from " + min + " to " + max);
    }
}
