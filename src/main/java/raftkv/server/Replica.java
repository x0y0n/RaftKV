package raftkv.server;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import raftkv.kv.KvStateMachine;
import raftkv.protocol.ErrorCode;
import raftkv.protocol.ProtocolException;
import raftkv.protocol.Reply;
import raftkv.protocol.Request;
import raftkv.protocol.RequestParser;
import raftkv.raft.LogEntry;
import raftkv.raft.LogRecord;
import raftkv.raft.Message;
import raftkv.raft.RaftNode;
import raftkv.storage.RecoveredLog;

/**
 * The logic of one node without threads, files or sockets: Raft, the data and the clients that wait. The
 * simulator runs exactly this class. Not thread-safe: only the event loop uses it.
 *
 * <p>A command is appended to the log, written to disk, committed, applied to the data and then answered.
 */
public final class Replica {

    /** Everything outside of this node. No method may block for long. */
    public interface Environment extends DurabilityGate.BatchWriter {
        /** For timeouts: never jumps. */
        long monotonicMillis();

        /** For timestamps in log entries: the time of day. */
        long wallClockMillis();

        /** Sends a message to another node. It may get lost. */
        void send(int to, Message message);
    }

    /** Limits the memory used when the disk is slower than the clients or the majority is not reachable. */
    private static final int MAX_UNAPPLIED_ENTRIES = 1_024;

    private final int id;
    private final Environment environment;
    private final Log eventLog;
    private final long startMillis;

    private final DurabilityGate gate;
    private final RaftNode raft;
    private final KvStateMachine store = new KvStateMachine();
    private long lastApplied;
    private long commands;

    /** Clients that wait for the result of the entry with this index. */
    private final Map<Long, CompletableFuture<Reply>> waiting = new HashMap<>();

    private String lastLoggedState = "";

    /**
     * @param cluster the ids of all nodes including this one
     * @param recovered what was found on disk
     * @param random decides the election timeouts
     */
    public Replica(int id, List<Integer> cluster, RecoveredLog recovered, Random random, Environment environment,
            Log eventLog) {
        this.id = id;
        this.environment = environment;
        this.eventLog = eventLog;
        this.startMillis = environment.monotonicMillis();
        this.gate = new DurabilityGate(environment);
        this.raft = new RaftNode(id, cluster, recovered.term(), recovered.votedFor(), recovered.entries(),
                environment::monotonicMillis, random, new RaftOutput());
    }

    private final class RaftOutput implements RaftNode.Output {
        @Override
        public long persist(LogRecord record) {
            return gate.persist(record);
        }

        @Override
        public void send(int to, Message message) {
            environment.send(to, message);
        }

        @Override
        public void sendWhenDurable(int to, Message message) {
            gate.whenDurable(() -> {
                if (to == id) {
                    raft.receive(message);
                } else {
                    environment.send(to, message);
                }
            });
        }
    }

    // --- events

    /** Must be called every few milliseconds. */
    public void tick() throws InterruptedException {
        raft.tick();
        finishEvent();
    }

    public void receive(Message message) throws InterruptedException {
        raft.receive(message);
        finishEvent();
    }

    /** The batch with this number is on disk. */
    public void batchDurable(long batch) throws InterruptedException {
        raft.batchDurable(batch);
        gate.batchDurable(batch);
        finishEvent();
    }

    /** Handles a request. The future is completed now or by a later event. */
    public void request(Request request, CompletableFuture<Reply> reply) throws InterruptedException {
        Reply immediate = answerWithoutLog(request);
        if (immediate != null) {
            // It may reveal a new term, so it waits for the disk like a message to another node.
            gate.whenDurable(() -> reply.complete(immediate));
        } else {
            waiting.put(raft.append(request.format(), environment.wallClockMillis()), reply);
        }
        finishEvent();
    }

    private void finishEvent() throws InterruptedException {
        applyCommittedEntries();
        if (raft.role() != RaftNode.Role.LEADER) {
            giveUpWaitingClients();
        }
        gate.startWriting();
        logStateChange();
    }

    // --- requests

    /** Returns null if the request must go through the log. */
    private Reply answerWithoutLog(Request request) {
        if (request instanceof Request.Status) {
            return status();
        }
        if (needsMilestone5(request)) {
            return new Reply.Error(ErrorCode.BAD_REQUEST, "ttlSeconds and @clientId/seq are not supported yet");
        }
        if (raft.role() != RaftNode.Role.LEADER) {
            return raft.leaderId() == RaftNode.NO_LEADER
                    ? new Reply.Error(ErrorCode.NO_LEADER, "no leader is known, try again")
                    : new Reply.Redirect(raft.leaderId());
        }
        if (raft.log().lastIndex() - lastApplied >= MAX_UNAPPLIED_ENTRIES) {
            return new Reply.Error(ErrorCode.OVERLOADED, "too many commands are waiting");
        }
        return null;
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
        fields.put("id", id);
        fields.put("role", raft.role());
        fields.put("term", raft.term());
        fields.put("leader", leaderName());
        fields.put("keys", store.size());
        fields.put("commands", commands);
        fields.put("last_index", raft.log().lastIndex());
        fields.put("commit_index", raft.commitIndex());
        fields.put("applied_index", lastApplied);
        fields.put("elections", raft.electionsStarted());
        fields.put("fsyncs", gate.durableBatches());
        fields.put("uptime_seconds", (environment.monotonicMillis() - startMillis) / 1_000);
        return new Reply.Status(fields);
    }

    // --- committed entries

    private void applyCommittedEntries() {
        // An entry may be committed by other nodes before it is on this disk. Then it has to wait.
        while (lastApplied < Math.min(raft.commitIndex(), raft.log().durableIndex())) {
            lastApplied++;
            LogEntry entry = raft.log().get(lastApplied);
            if (entry.command().equals(RaftNode.NO_OP)) {
                continue;
            }
            Reply reply = store.apply(parse(entry));
            CompletableFuture<Reply> client = waiting.remove(lastApplied);
            if (client != null) {
                commands++;
                client.complete(reply);
            }
        }
    }

    /** The next leader may keep or replace the entries of these clients, so nobody knows the outcome yet. */
    private void giveUpWaitingClients() {
        Reply unknown = new Reply.Error(ErrorCode.UNKNOWN_OUTCOME, "leadership lost, it may or may not be executed");
        for (CompletableFuture<Reply> client : waiting.values()) {
            gate.whenDurable(() -> client.complete(unknown)); // reveals that there is a new term
        }
        waiting.clear();
    }

    private static Request parse(LogEntry entry) {
        try {
            return RequestParser.parse(entry.command());
        } catch (ProtocolException e) {
            throw new IllegalStateException("invalid command in log entry " + entry.index(), e);
        }
    }

    // --- information

    private void logStateChange() {
        String state = raft.role() + " " + raft.term() + " " + raft.leaderId();
        if (!state.equals(lastLoggedState)) {
            lastLoggedState = state;
            eventLog.info("role", "role", raft.role(), "term", raft.term(), "leader", leaderName());
        }
    }

    private String leaderName() {
        return raft.leaderId() == RaftNode.NO_LEADER ? "none" : String.valueOf(raft.leaderId());
    }

    public RaftNode raft() {
        return raft;
    }

    public KvStateMachine store() {
        return store;
    }

    /** The last entry whose command was executed on this node. */
    public long lastApplied() {
        return lastApplied;
    }
}
