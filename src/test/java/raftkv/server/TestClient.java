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
