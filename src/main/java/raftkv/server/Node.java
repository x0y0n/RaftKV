package raftkv.server;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import raftkv.kv.KvStateMachine;
import raftkv.protocol.ErrorCode;
import raftkv.protocol.Reply;
import raftkv.protocol.Request;

/** One running server: connects the client port, the event loop and the data. */
public final class Node implements AutoCloseable {

    private static final int MAX_CONNECTIONS = 1_000;
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(5);

    /** A request and the place where the waiting connection thread gets the reply. */
    private record ClientRequest(Request request, CompletableFuture<Reply> reply) {}

    private final Config config;
    private final Log log;
    private final long startNanos = System.nanoTime();

    // Only the event loop may touch these two.
    private final KvStateMachine store = new KvStateMachine();
    private long commands;

    private final EventLoop<ClientRequest> loop;
    private final ClientServer clientServer;

    public Node(Config config) throws IOException {
        this.config = config;
        this.log = new Log(config.id());
        this.loop = new EventLoop<>(this::handle, this::stopProcess);
        this.clientServer = new ClientServer(
                new InetSocketAddress(config.host(), config.clientPort()),
                this::submit, MAX_CONNECTIONS, REQUEST_TIMEOUT, log);
        log.info("node_started", "host", config.host(), "client_port", clientPort());
    }

    public int clientPort() {
        return clientServer.port();
    }

    private CompletableFuture<Reply> submit(Request request) throws InterruptedException {
        CompletableFuture<Reply> reply = new CompletableFuture<>();
        loop.submit(new ClientRequest(request, reply));
        return reply;
    }

    private void handle(ClientRequest event) {
        event.reply().complete(execute(event.request()));
    }

    private Reply execute(Request request) {
        if (request instanceof Request.Status) {
            return status();
        }
        if (needsMilestone5(request)) {
            return new Reply.Error(ErrorCode.BAD_REQUEST, "ttlSeconds and @clientId/seq are not supported yet");
        }
        commands++;
        return store.apply(request);
    }

    /** Ignoring these options silently would break a promise to the client. */
    private static boolean needsMilestone5(Request request) {
        return switch (request) {
            case Request.Put put -> put.id() != null || put.ttlSeconds() != Request.NO_TTL;
            case Request.Delete delete -> delete.id() != null;
            default -> false;
        };
    }

    private Reply status() {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("id", config.id());
        fields.put("keys", store.size());
        fields.put("commands", commands);
        fields.put("uptime_seconds", Duration.ofNanos(System.nanoTime() - startNanos).toSeconds());
        return new Reply.Status(fields);
    }

    /** The state may be half changed, so nobody may use it any more, not even a shutdown hook. */
    private void stopProcess(Throwable failure) {
        log.error("node_failed", failure);
        Runtime.getRuntime().halt(1);
    }

    @Override
    public void close() throws IOException {
        clientServer.close();
        loop.close();
    }
}
