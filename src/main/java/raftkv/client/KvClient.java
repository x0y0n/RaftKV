package raftkv.client;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.SortedMap;
import java.util.UUID;
import raftkv.protocol.Address;
import raftkv.protocol.LineReader;
import raftkv.protocol.ProtocolException;
import raftkv.protocol.RequestParser;

/** Sends commands to a cluster over TCP. {@link ClientSession} decides what to send where. Not thread-safe. */
public final class KvClient implements AutoCloseable {

    private static final int CONNECT_TIMEOUT_MILLIS = 500;

    private final SortedMap<Integer, Address> nodes;
    private final ClientSession session;
    private Socket socket; // null while there is no connection
    private int connectedTo;
    private LineReader replies;

    /** @param timeout how long to try. The last attempt may take a third longer. */
    public KvClient(SortedMap<Integer, Address> nodes, Duration timeout) {
        this.nodes = nodes;
        this.session = new ClientSession(
                List.copyOf(nodes.keySet()), UUID.randomUUID().toString(), timeout.toMillis(), new Random());
    }

    /** Returns the reply line. If there is none, the line is an {@code ERR} that says whether it may be executed. */
    public String execute(String command) throws InterruptedException {
        String result = session.begin(command, nowMillis());
        while (result == null) {
            result = attempt();
            if (result == null) {
                Thread.sleep(session.pauseMillis());
            }
        }
        return result;
    }

    private String attempt() {
        if (!connect()) {
            return session.onUnreachable(nowMillis());
        }
        String reply = send(session.line());
        if (reply == null) {
            // A late reply on this connection could be mistaken for the reply to the next command.
            close();
            return session.onNoReply(nowMillis());
        }
        return session.onReply(reply, nowMillis());
    }

    private boolean connect() {
        if (socket != null && connectedTo == session.target()) {
            return true;
        }
        close();
        Address address = nodes.get(session.target());
        Socket newSocket = new Socket();
        try {
            newSocket.connect(new InetSocketAddress(address.host(), address.port()), CONNECT_TIMEOUT_MILLIS);
            newSocket.setTcpNoDelay(true);
            newSocket.setSoTimeout(Math.toIntExact(session.attemptTimeoutMillis()));
            replies = new LineReader(newSocket.getInputStream(), RequestParser.MAX_LINE_BYTES);
        } catch (IOException e) {
            closeQuietly(newSocket);
            return false;
        }
        socket = newSocket;
        connectedTo = session.target();
        return true;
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

    private static long nowMillis() {
        return System.nanoTime() / 1_000_000;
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
