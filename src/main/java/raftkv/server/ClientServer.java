package raftkv.server;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import raftkv.protocol.ErrorCode;
import raftkv.protocol.LineReader;
import raftkv.protocol.ProtocolException;
import raftkv.protocol.Reply;
import raftkv.protocol.Request;
import raftkv.protocol.RequestParser;

/** Speaks the text protocol with clients. Each connection has one open request at a time. */
public final class ClientServer implements AutoCloseable {

    /** Starts a request. The future gets the reply as soon as the request is finished. */
    public interface Handler {
        CompletableFuture<Reply> submit(Request request) throws InterruptedException;
    }

    private final Handler handler;
    private final Duration requestTimeout;
    private final TcpServer server;

    public ClientServer(
            InetSocketAddress address, Handler handler, int maxConnections, Duration requestTimeout, Log log)
            throws IOException {
        this.handler = handler;
        this.requestTimeout = requestTimeout;
        this.server = new TcpServer("client-acceptor", address, maxConnections, this::serve,
                socket -> write(socket, new Reply.Error(ErrorCode.OVERLOADED, "too many connections")), log);
        server.start();
    }

    public int port() {
        return server.port();
    }

    private void serve(Socket socket) throws IOException, InterruptedException {
        LineReader lines = new LineReader(socket.getInputStream(), RequestParser.MAX_LINE_BYTES);
        Reply reply = nextReply(lines);
        while (reply != null) {
            write(socket, reply);
            reply = nextReply(lines);
        }
    }

    /** Reads and executes one request. Returns null if the client has closed the connection. */
    private Reply nextReply(LineReader lines) throws IOException, InterruptedException {
        try {
            String line = lines.readLine();
            if (line == null) {
                return null;
            }
            Reply timedOut = new Reply.Error(
                    ErrorCode.UNKNOWN_OUTCOME, "no result in time, the command may still be executed");
            return handler.submit(RequestParser.parse(line))
                    .completeOnTimeout(timedOut, requestTimeout.toMillis(), TimeUnit.MILLISECONDS)
                    .join();
        } catch (ProtocolException e) {
            return new Reply.Error(e.code(), e.getMessage());
        }
    }

    private static void write(Socket socket, Reply reply) throws IOException {
        socket.getOutputStream().write((reply.format() + "\n").getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public void close() throws IOException {
        server.close();
    }
}
