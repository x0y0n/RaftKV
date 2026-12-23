package raftkv.server;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import raftkv.protocol.ErrorCode;
import raftkv.protocol.LineReader;
import raftkv.protocol.ProtocolException;
import raftkv.protocol.Reply;
import raftkv.protocol.Request;
import raftkv.protocol.RequestParser;

/** Accepts client connections. Each connection has its own virtual thread and one open request at a time. */
public final class ClientServer implements AutoCloseable {

    /** Starts a request. The future gets the reply as soon as the request is finished. */
    public interface Handler {
        CompletableFuture<Reply> submit(Request request) throws InterruptedException;
    }

    private final ServerSocket serverSocket = new ServerSocket();
    private final Set<Socket> connections = ConcurrentHashMap.newKeySet();
    private final Semaphore freePlaces;
    private final Handler handler;
    private final Duration requestTimeout;
    private final Log log;

    public ClientServer(
            InetSocketAddress address, Handler handler, int maxConnections, Duration requestTimeout, Log log)
            throws IOException {
        this.handler = handler;
        this.freePlaces = new Semaphore(maxConnections);
        this.requestTimeout = requestTimeout;
        this.log = log;
        serverSocket.bind(address);
        // Not a daemon thread: it keeps the process alive.
        Thread.ofPlatform().name("client-acceptor").start(this::acceptLoop);
    }

    public int port() {
        return serverSocket.getLocalPort();
    }

    private void acceptLoop() {
        while (!serverSocket.isClosed()) {
            try {
                Socket socket = serverSocket.accept();
                if (freePlaces.tryAcquire()) {
                    connections.add(socket);
                    Thread.startVirtualThread(() -> serve(socket));
                } else {
                    refuse(socket);
                }
            } catch (IOException e) {
                if (!serverSocket.isClosed()) {
                    log.error("accept_failed", e);
                }
            }
        }
        // Also covers a connection that was accepted while close() was running.
        closeConnections();
    }

    private void refuse(Socket socket) throws IOException {
        try (socket) {
            write(socket, new Reply.Error(ErrorCode.OVERLOADED, "too many connections"));
        }
    }

    private void serve(Socket socket) {
        try (socket) {
            socket.setTcpNoDelay(true);
            LineReader lines = new LineReader(socket.getInputStream(), RequestParser.MAX_LINE_BYTES);
            Reply reply = nextReply(lines);
            while (reply != null) {
                write(socket, reply);
                reply = nextReply(lines);
            }
        } catch (IOException disconnected) {
            // Normal: clients may leave at any time.
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            connections.remove(socket);
            freePlaces.release();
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
        serverSocket.close();
        closeConnections();
    }

    private void closeConnections() {
        for (Socket socket : connections) {
            try {
                socket.close();
            } catch (IOException e) {
                log.error("close_failed", e);
            }
        }
    }
}
