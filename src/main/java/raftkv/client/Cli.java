package raftkv.client;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.PrintStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.stream.Collectors;
import raftkv.protocol.LineReader;
import raftkv.protocol.ProtocolException;
import raftkv.protocol.RequestParser;
import raftkv.protocol.Tokens;

/** Command line client. Runs one command from the arguments, or every line of the input. */
public final class Cli {

    public static final String USAGE = "<host>:<port> [command]";

    private Cli() {}

    /** Returns the exit code: 0 for success, 1 for an error, 2 for wrong arguments. */
    public static int run(List<String> args, BufferedReader input, PrintStream out) {
        String[] address = args.isEmpty() ? new String[0] : args.get(0).split(":");
        if (address.length != 2 || !address[1].matches("[0-9]{1,5}") || Integer.parseInt(address[1]) > 65_535) {
            out.println("usage: " + USAGE);
            return 2;
        }
        try (Socket socket = new Socket(address[0], Integer.parseInt(address[1]))) {
            LineReader replies = new LineReader(socket.getInputStream(), RequestParser.MAX_LINE_BYTES);
            if (args.size() > 1) {
                // The shell has already removed the quotes, so add them again where needed.
                String command = args.stream().skip(1).map(Tokens::quoteIfNeeded).collect(Collectors.joining(" "));
                String reply = send(socket, replies, command, out);
                return reply == null || reply.startsWith("ERR ") ? 1 : 0;
            }
            for (String line = input.readLine(); line != null; line = input.readLine()) {
                if (!line.isBlank() && send(socket, replies, line, out) == null) {
                    return 1;
                }
            }
            return 0;
        } catch (IOException e) {
            out.println("connection failed: " + e.getMessage());
            return 1;
        }
    }

    /** Sends one command and prints the reply. Returns null if the connection broke before the reply. */
    private static String send(Socket socket, LineReader replies, String command, PrintStream out) {
        String reply;
        try {
            socket.getOutputStream().write((command + "\n").getBytes(StandardCharsets.UTF_8));
            reply = replies.readLine();
        } catch (IOException | ProtocolException e) {
            reply = null;
        }
        out.println(reply != null ? reply : "connection lost, the command may or may not have been executed");
        return reply;
    }
}
