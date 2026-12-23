package raftkv.server;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import raftkv.protocol.Reply;
import raftkv.protocol.Request;
import raftkv.raft.Message;
import raftkv.storage.LogFile;
import raftkv.storage.RecoveredLog;

/** One running server: connects the replica with real threads, sockets, clocks and files. */
public final class Node implements AutoCloseable {

    private static final int MAX_CONNECTIONS = 1_000;
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(5);
    private static final int TICK_MILLIS = 10;

    private sealed interface Event {}

    /** A request and the place where the waiting connection thread gets the reply. */
    private record ClientRequest(Request request, CompletableFuture<Reply> reply) implements Event {}

    private record PeerMessage(Message message) implements Event {}

    private record BatchDurable(long batch) implements Event {}

    private record Tick() implements Event {}

    private final LogFile logFile; // only used by the writer thread after the constructor
    private final Replica replica; // only used by the event loop after the constructor
    private final EventLoop<Event> loop;
    private final EventLoop<DurabilityGate.Batch> writer;
    private PeerTransport peers; // null in a cluster of one node
    private ClientServer clientServer;
    private Thread ticker;

    public Node(Config config) throws IOException {
        this(config, LogFile.open(config.dataDir()), REQUEST_TIMEOUT, stopProcess(config));
    }

    /** @param onFatal called if the event loop or a disk operation fails. The node must not be used after that. */
    public Node(Config config, LogFile logFile, Duration requestTimeout, Consumer<Throwable> onFatal)
            throws IOException {
        Log log = new Log(config.id());
        RecoveredLog recovered = logFile.recovered();
        log.info("log_recovered", "term", recovered.term(), "entries", recovered.entries().size(),
                "truncated_bytes", recovered.truncatedBytes());
        this.logFile = logFile;
        this.replica = new Replica(
                config.id(), config.cluster(), config.maxEntries(), recovered, new Random(),
                new RealEnvironment(), log);
        this.loop = new EventLoop<>("event-loop", this::handle, onFatal);
        this.writer = new EventLoop<>("log-writer", this::writeToDisk, onFatal);
        try {
            if (config.cluster().size() > 1) {
                peers = new PeerTransport(config.id(), config.host(), config.nodes(), config.maxEntries(),
                        message -> loop.submit(new PeerMessage(message)), log);
                peers.start(); // only now, because the answer to the first message already needs the field peers
            }
            clientServer = new ClientServer(
                    new InetSocketAddress(config.host(), config.clientPort()),
                    this::submit, MAX_CONNECTIONS, requestTimeout, log);
        } catch (IOException e) {
            close();
            throw e;
        }
        // Started last: the first tick may already send messages.
        ticker = Thread.ofVirtual().name("ticker").start(this::tickForever);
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

    private void tickForever() {
        try {
            while (true) {
                Thread.sleep(TICK_MILLIS);
                loop.submit(new Tick());
            }
        } catch (InterruptedException closed) {
            // close() was called
        }
    }

    /** Runs on the event loop. */
    private void handle(Event event) throws InterruptedException {
        switch (event) {
            case Tick() -> replica.tick();
            case PeerMessage(Message message) -> replica.receive(message);
            case BatchDurable(long batch) -> replica.batchDurable(batch);
            case ClientRequest(Request request, CompletableFuture<Reply> reply) -> replica.request(request, reply);
        }
    }

    /** Runs on the log-writer thread. An exception ends this thread, so a failed fsync is never retried. */
    private void writeToDisk(DurabilityGate.Batch batch) throws IOException, InterruptedException {
        logFile.append(batch.records());
        loop.submit(new BatchDurable(batch.number()));
    }

    /** Called by the replica, so everything here runs on the event loop and must not block. */
    private final class RealEnvironment implements Replica.Environment {
        @Override
        public long monotonicMillis() {
            return System.nanoTime() / 1_000_000;
        }

        @Override
        public long wallClockMillis() {
            return System.currentTimeMillis();
        }

        @Override
        public void write(DurabilityGate.Batch batch) throws InterruptedException {
            writer.submit(batch); // its queue is never full, because there is only one batch at a time
        }

        @Override
        public void send(int to, Message message) {
            peers.send(to, message);
        }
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
        if (ticker != null) {
            ticker.interrupt();
        }
        if (clientServer != null) {
            clientServer.close();
        }
        if (peers != null) {
            peers.close();
        }
        loop.close();
        writer.close();
        logFile.close();
    }
}
