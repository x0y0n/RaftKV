package raftkv.client;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.PrintStream;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.stream.Collectors;
import raftkv.protocol.Address;
import raftkv.protocol.Tokens;

/** Command line client. Runs one command from the arguments, or every line of the input. */
public final class Cli {

    public static final String USAGE = "<host>:<port> | 1=<host>:<port>,2=<host>:<port>,... [command]";
    /** Longer than the timeout of the server, so that the server can report its own timeout. */
    public static final Duration TIMEOUT = Duration.ofSeconds(10);

    /** Key for a single address without an id. Real ids start at 1, so a redirect is shown to the user. */
    private static final int UNKNOWN_ID = 0;

    private Cli() {}

    /** Returns the exit code: 0 for success, 1 for an error, 2 for wrong arguments. */
    public static int run(List<String> args, BufferedReader input, PrintStream out, Duration timeout) {
        SortedMap<Integer, Address> nodes;
        try {
            nodes = parseNodes(args.isEmpty() ? "" : args.get(0));
        } catch (IllegalArgumentException e) {
            out.println("usage: " + USAGE);
            return 2;
        }
        try (KvClient client = new KvClient(nodes, timeout)) {
            if (args.size() > 1) {
                // The shell has already removed the quotes, so add them again where needed.
                String command = args.stream().skip(1).map(Tokens::quoteIfNeeded).collect(Collectors.joining(" "));
                String reply = client.execute(command);
                out.println(reply);
                return reply.startsWith("ERR ") ? 1 : 0;
            }
            int exitCode = 0;
            for (String line = input.readLine(); line != null; line = input.readLine()) {
                if (!line.isBlank()) {
                    String reply = client.execute(line);
                    out.println(reply);
                    if (reply.startsWith("ERR UNKNOWN_OUTCOME ") || reply.startsWith("ERR NO_LEADER ")) {
                        exitCode = 1; // a script must notice that a command may be missing
                    }
                }
            }
            return exitCode;
        } catch (IOException e) {
            out.println("cannot read the input: " + e.getMessage());
            return 1;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return 1;
        }
    }

    private static SortedMap<Integer, Address> parseNodes(String text) {
        return text.contains("=")
                ? Address.parseCluster(text)
                : new TreeMap<>(Map.of(UNKNOWN_ID, Address.parse(text)));
    }
}
