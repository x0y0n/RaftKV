package raftkv.server;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import raftkv.protocol.Reply;
import raftkv.protocol.Request;
import raftkv.storage.LogFile;
import raftkv.storage.RecoveredLog;

/** One running server: connects the client port, the event loop, the log-writer thread and the disk. */
public final class Node implements AutoCloseable {

    private static final int MAX_CONNECTIONS = 1_000;
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(5);

    private sealed interface Event {}

    /** A request and the place where the waiting connection thread gets the reply. */
    private record ClientRequest(Request request, CompletableFuture<Reply> reply) implements Event {}

    private record BatchDurable(long batch) implements Event {}

    private final LogFile logFile; // only used by the writer thread after the constructor
    private final Replica replica; // only used by the event loop after the constructor
    private final EventLoop<Event> loop;
    private final EventLoop<Replica.Batch> writer;
    private final ClientServer clientServer;

    public Node(Config config) throws IOException {
        this(config, LogFile.open(config.dataDir()), REQUEST_TIMEOUT, stopProcess(config));
    }

    /** @param onFatal called if the event loop or a disk operation fails. The node must not be used after that. */
    public Node(Config config, LogFile logFile, Duration requestTimeout, Consumer<Throwable> onFatal)
            throws IOException {
        Log log = new Log(config.id());
        RecoveredLog recovered = logFile.recovered();
        log.info("log_recovered", "entries", recovered.entries().size(),
                "truncated_bytes", recovered.truncatedBytes());
        this.logFile = logFile;
        this.replica = new Replica(
                config.id(), recovered.entries(), System::currentTimeMillis, this::startWriting);
        this.loop = new EventLoop<>("event-loop", this::handle, onFatal);
        this.writer = new EventLoop<>("log-writer", this::writeToDisk, onFatal);
        try {
            this.clientServer = new ClientServer(
                    new InetSocketAddress(config.host(), config.clientPort()),
                    this::submit, MAX_CONNECTIONS, requestTimeout, log);
        } catch (IOException e) {
            closeInternals();
            throw e;
        }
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

    /** Runs on the event loop. */
    private void handle(Event event) throws InterruptedException {
        switch (event) {
            case ClientRequest(Request request, CompletableFuture<Reply> reply) -> replica.request(request, reply);
            case BatchDurable(long batch) -> replica.batchDurable(batch);
        }
    }

    /** Runs on the event loop. Never blocks, because there is at most one batch at a time. */
    private void startWriting(Replica.Batch batch) throws InterruptedException {
        writer.submit(batch);
    }

    /** Runs on the log-writer thread. An exception ends this thread, so a failed fsync is never retried. */
    private void writeToDisk(Replica.Batch batch) throws IOException, InterruptedException {
        logFile.append(batch.records());
        loop.submit(new BatchDurable(batch.number()));
    }

    /** Ends the process at once. The state may be half changed, so not even a shutdown hook may use it. */
    public static Consumer<Throwable> stopProcess(Config config) {
        return failure -> {
            try {
                new Log(config.id()).error("node_failed", failure);
            } finally {
                Runtime.getRuntime().halt(1); // also if logging fails, for example without memory
            }
        };
    }

    @Override
    public void close() throws IOException {
        clientServer.close();
        closeInternals();
    }

    private void closeInternals() throws IOException {
        loop.close();
        writer.close();
        logFile.close();
    }
}
