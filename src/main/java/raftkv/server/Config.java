package raftkv.server;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Settings of one node. Client port 0 means "any free port". */
public record Config(int id, String host, int clientPort, Path dataDir) {

    public static final String USAGE =
            "--id <number> --client-port <port> [--host <address to listen on>] [--data-dir <directory>]";

    /** There is no authentication, so a node is only reachable from outside if that is configured. */
    private static final String DEFAULT_HOST = "127.0.0.1";

    private static final Set<String> OPTIONS = Set.of("--id", "--client-port", "--host", "--data-dir");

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
        int id = number(options, "--id", 1, Integer.MAX_VALUE);
        return new Config(
                id,
                options.getOrDefault("--host", DEFAULT_HOST),
                number(options, "--client-port", 0, 65_535),
                Path.of(options.getOrDefault("--data-dir", "data/node-" + id)));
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
