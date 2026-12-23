package raftkv;

import java.io.BufferedReader;
import java.io.Console;
import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import raftkv.client.Cli;
import raftkv.server.Config;
import raftkv.server.Node;

/** Entry point: {@code server ...} runs a node, {@code cli ...} runs the client. */
public final class Main {

    private static final String USAGE = """
            usage: java -jar raftkv.jar server %s
                   java -jar raftkv.jar cli %s""".formatted(Config.USAGE, Cli.USAGE);

    private Main() {}

    public static void main(String[] args) {
        List<String> options = List.of(args).subList(Math.min(1, args.length), args.length);
        switch (args.length == 0 ? "" : args[0]) {
            case "server" -> startServer(options);
            case "cli" -> System.exit(runCli(options));
            default -> exit(USAGE, 2);
        }
    }

    private static void startServer(List<String> options) {
        try {
            new Node(Config.parse(options)); // its threads keep the process running
        } catch (IllegalArgumentException e) {
            exit(e.getMessage() + "\n" + USAGE, 2);
        } catch (IOException e) {
            exit("cannot start: " + e.getMessage(), 1);
        }
    }

    /** A console knows its own character set, which on Windows is usually not UTF-8. Pipes and files use UTF-8. */
    private static int runCli(List<String> options) {
        Console console = System.console();
        if (console != null) {
            return Cli.run(options, new BufferedReader(console.reader()), System.out, Cli.TIMEOUT);
        }
        return Cli.run(
                options,
                new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8)),
                new PrintStream(new FileOutputStream(FileDescriptor.out), true, StandardCharsets.UTF_8),
                Cli.TIMEOUT);
    }

    private static void exit(String message, int code) {
        System.err.println(message);
        System.exit(code);
    }
}
