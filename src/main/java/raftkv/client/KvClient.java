package raftkv.client;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.SortedMap;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import raftkv.protocol.Address;
import raftkv.protocol.LineReader;
import raftkv.protocol.ProtocolException;
import raftkv.protocol.Reply;
import raftkv.protocol.Request;
import raftkv.protocol.RequestParser;

/**
 * Sends commands to the leader of a cluster, one at a time. Not thread-safe.
 *
 * <p>Every client has a random id and numbers its writes. If the outcome of a write is unknown, the client repeats it
 * with the same number, and the servers execute it only once. A repeated read needs no number: it changes no data.
 */
public final class KvClient implements AutoCloseable {

    private static final int CONNECT_TIMEOUT_MILLIS = 500;
    private static final int MIN_PAUSE_MILLIS = 20;
    private static final int MAX_PAUSE_MILLIS = 100;

    private final SortedMap<Integer, Address> nodes;
    private final Duration timeout;
    private final String clientId = UUID.randomUUID().toString();
    private long lastSeq;
    private int target;
    private Socket socket; // null while there is no connection
    private LineReader replies;

    /** @param timeout how long to try. The last attempt may take a third longer. */
    public KvClient(SortedMap<Integer, Address> nodes, Duration timeout) {
        this.nodes = nodes;
        this.timeout = timeout;
        this.target = nodes.firstKey();
    }

    /** Returns the reply line. If there is none, the line is an {@code ERR} that says whether it may be executed. */
    public String execute(String command) throws InterruptedException {
        String line;
        try {
            line = withId(command);
        } catch (ProtocolException e) {
            return new Reply.Error(e.code(), e.getMessage()).format();
        }
        long start = System.nanoTime();
        boolean maybeExecuted = false;
        String problem;
        do {
            if (!connect()) {
                problem = "node " + target + " is not reachable";
                useNextNode();
            } else {
                String reply = send(line);
                problem = reply == null ? "no reply from node " + target : "last reply: " + reply;
                if (reply == null || reply.startsWith("ERR UNKNOWN_OUTCOME ")) {
                    maybeExecuted = true;
                    useNextNode();
                } else if (reply.startsWith("ERR NO_LEADER ")) {
                    useNextNode();
                } else if (reply.startsWith("REDIRECT ")) {
                    int leader = Integer.parseInt(reply.substring("REDIRECT ".length()));
                    if (!nodes.containsKey(leader)) {
                        return maybeExecuted ? unknownOutcome(problem) : reply;
                    }
                    useNode(leader);
                } else if (!reply.startsWith("ERR OVERLOADED ")) {
                    return reply;
                }
            }
            Thread.sleep(ThreadLocalRandom.current().nextInt(MIN_PAUSE_MILLIS, MAX_PAUSE_MILLIS));
        } while (System.nanoTime() - start < timeout.toNanos());
        return maybeExecuted ? unknownOutcome(problem) : "ERR NO_LEADER the command was not executed, " + problem;
    }

    private static String unknownOutcome(String problem) {
        return "ERR UNKNOWN_OUTCOME the command may or may not have been executed, " + problem;
    }

    /** Numbers a write, unless the user already did. Also makes sure that the command is exactly one valid line. */
    private String withId(String command) throws ProtocolException {
        Request request = RequestParser.parse(command);
        boolean isWrite = request instanceof Request.Put || request instanceof Request.Delete;
        return isWrite && request.id() == null ? "@" + clientId + "/" + ++lastSeq + " " + command : command;
    }

    private boolean connect() {
        if (socket != null) {
            return true;
        }
        Address address = nodes.get(target);
        Socket newSocket = new Socket();
        try {
            newSocket.connect(new InetSocketAddress(address.host(), address.port()), CONNECT_TIMEOUT_MILLIS);
            newSocket.setTcpNoDelay(true);
            newSocket.setSoTimeout(Math.toIntExact(timeout.dividedBy(3).toMillis())); // leaves time for other nodes
            replies = new LineReader(newSocket.getInputStream(), RequestParser.MAX_LINE_BYTES);
            socket = newSocket;
            return true;
        } catch (IOException e) {
            closeQuietly(newSocket);
            return false;
        }
    }

    /** Returns null if there was no complete reply. The node may have received the command nevertheless. */
    private String send(String line) {
        try {
            socket.getOutputStream().write((line + "\n").getBytes(StandardCharsets.UTF_8));
            return replies.readLine();
        } catch (IOException | ProtocolException e) {
            return null;
        }
    }

    private void useNextNode() {
        List<Integer> ids = new ArrayList<>(nodes.keySet());
        useNode(ids.get((ids.indexOf(target) + 1) % ids.size()));
    }

    /** Always opens a new connection. A late reply on the old one could be mistaken for the reply to the next command. */
    private void useNode(int id) {
        close();
        target = id;
    }

    @Override
    public void close() {
        if (socket != null) {
            closeQuietly(socket);
            socket = null;
        }
    }

    private static void closeQuietly(Socket socket) {
        try {
            socket.close();
        } catch (IOException e) {
            // The connection is not used any more, so there is nothing to lose.
        }
    }
}
