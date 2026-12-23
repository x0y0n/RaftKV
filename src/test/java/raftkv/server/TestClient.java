package raftkv.server;

import java.io.IOException;
import java.net.InetAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import raftkv.protocol.LineReader;
import raftkv.protocol.RequestParser;

/** A raw protocol connection for tests. */
public final class TestClient implements AutoCloseable {

    private final Socket socket;
    private final LineReader replies;

    public TestClient(int port) throws IOException {
        socket = new Socket(InetAddress.getLoopbackAddress(), port);
        socket.setSoTimeout(30_000);
        replies = new LineReader(socket.getInputStream(), RequestParser.MAX_LINE_BYTES);
    }

    /** Waits until the node behind this port is the leader. */
    public static TestClient connectToLeader(int port) throws Exception {
        TestClient client = new TestClient(port);
        long deadline = System.nanoTime() + 30_000_000_000L;
        for (String status = ""; !status.contains(" role=LEADER "); status = client.send("STATUS")) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("the node did not become leader");
            }
        }
        return client;
    }

    public void write(String text) throws IOException {
        socket.getOutputStream().write(text.getBytes(StandardCharsets.UTF_8));
    }

    /** Returns null if the server closed the connection. */
    public String readReply() throws Exception {
        return replies.readLine();
    }

    public String send(String line) throws Exception {
        write(line + "\n");
        return readReply();
    }

    @Override
    public void close() throws IOException {
        socket.close();
    }
}
