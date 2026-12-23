package raftkv.sim;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import raftkv.protocol.ErrorCode;
import raftkv.protocol.Reply;
import raftkv.raft.LogEntry;
import raftkv.raft.RaftLog;

/**
 * Simulated clients and a record of what they saw. Like the real client, each has a random id and one command at a
 * time, and repeats a command without a clear answer with the same number, also at another node.
 */
final class History {

    /** One command from the first attempt to the end. */
    static final class Operation {
        final String line;
        final long start;
        long end = Long.MAX_VALUE; // never, as long as there is no result
        Reply result; // null if the outcome is unknown
        LogEntry answeredBy; // the attempt that gave the result
        final List<LogEntry> attempts = new ArrayList<>(); // only those that a leader accepted

        Operation(String line, long start) {
            this.line = line;
            this.start = start;
        }

        @Override
        public String toString() {
            return line + " [" + start + "-" + end + "] " + result + " " + attempts;
        }
    }

    private static final class Client {
        String id;
        long seq;
        int target;
    }

    private static final int KEYS = 8;
    private static final int ATTEMPT_TIMEOUT = 1_000;
    private static final int GIVE_UP_AFTER = 8_000;

    private final Simulation simulation;
    private final Random random;
    private final long until;
    final List<Operation> operations = new ArrayList<>();
    private int clientCount;

    History(Simulation simulation, int clients, long until) {
        this.simulation = simulation;
        this.random = simulation.random;
        this.until = until;
        for (int i = 0; i < clients; i++) {
            Client client = new Client();
            client.target = randomNode();
            startNewProcess(client);
            nextOperation(client);
        }
    }

    private void startNewProcess(Client client) {
        client.id = "c" + ++clientCount;
        client.seq = 0;
    }

    private void nextOperation(Client client) {
        simulation.schedule(1 + random.nextInt(60), () -> {
            if (simulation.now() < until) {
                if (random.nextInt(100) == 0) {
                    startNewProcess(client);
                }
                Operation operation = new Operation(randomCommand(client), simulation.now());
                operations.add(operation);
                attempt(client, operation);
            }
        });
    }

    private String randomCommand(Client client) {
        String key = "k" + random.nextInt(KEYS);
        String put = "PUT " + key + " v" + operations.size(); // every value is unique
        return switch (random.nextInt(20)) {
            case 0, 1, 2, 3, 4 -> nextId(client) + put;
            case 5, 6, 7, 8 -> nextId(client) + put + " " + (1 + random.nextInt(4));
            case 9, 10, 11 -> nextId(client) + "DELETE " + key;
            case 12 -> client.seq > 1 ? "@" + client.id + "/" + (client.seq - 1) + " " + put : "GET " + key; // wrong
            case 13 -> client.seq > 0 ? "@" + client.id + "/" + client.seq + " " + put : "GET " + key; // wrong
            default -> "GET " + key;
        };
    }

    private static String nextId(Client client) {
        return "@" + client.id + "/" + ++client.seq + " ";
    }

    private void attempt(Client client, Operation operation) {
        if (simulation.now() - operation.start > GIVE_UP_AFTER) {
            nextOperation(client);
            return;
        }
        Simulation.Machine machine = simulation.machines.get(client.target);
        if (machine.replica == null) {
            tryLater(client, operation); // connection refused
            return;
        }
        RaftLog log = machine.raft().log();
        long lastIndex = log.lastIndex();
        boolean[] finished = {false};
        var future = simulation.request(client.target, operation.line);
        LogEntry entry = machine.replica != null && log.lastIndex() > lastIndex ? log.get(log.lastIndex()) : null;
        if (entry != null) {
            operation.attempts.add(entry);
        }
        future.thenAccept(reply -> {
            if (!finished[0]) {
                finished[0] = true;
                handle(client, operation, entry, reply);
            }
        });
        simulation.schedule(ATTEMPT_TIMEOUT, () -> {
            if (!finished[0]) {
                finished[0] = true; // also covers a crash of the node
                tryLater(client, operation);
            }
        });
    }

    private void handle(Client client, Operation operation, LogEntry entry, Reply reply) {
        if (reply instanceof Reply.Redirect(int leader)) {
            client.target = leader;
            simulation.schedule(1, () -> attempt(client, operation));
        } else if (reply instanceof Reply.Error error
                && error.code() != ErrorCode.STALE_SEQUENCE && error.code() != ErrorCode.SEQUENCE_REUSED) {
            tryLater(client, operation);
        } else {
            operation.end = simulation.now();
            operation.result = reply;
            operation.answeredBy = entry;
            nextOperation(client);
        }
    }

    private void tryLater(Client client, Operation operation) {
        client.target = randomNode();
        simulation.schedule(20 + random.nextInt(100), () -> attempt(client, operation));
    }

    private int randomNode() {
        return 1 + random.nextInt(simulation.machines.size());
    }

    long acknowledged() {
        return operations.stream().filter(operation -> operation.result != null).count();
    }

    long refused() {
        return operations.stream().filter(operation -> operation.result instanceof Reply.Error).count();
    }

    /** Writes that are in the log more than once. */
    long repeatedInLog(List<LogEntry> committed) {
        return operations.stream()
                .filter(operation -> operation.line.startsWith("@")
                        && operation.attempts.stream().filter(entry -> isIn(committed, entry)).count() > 1)
                .count();
    }

    private static boolean isIn(List<LogEntry> committed, LogEntry entry) {
        return entry.index() <= committed.size() && committed.get((int) entry.index() - 1).equals(entry);
    }

    /**
     * Checks that the results are linearizable. The log already is one order of all commands, so it is enough to
     * check that this order fits: every result is what a simple model gives in log order, and a command that ended
     * before another one started also comes first in the log. Returns the problems.
     */
    List<String> check(List<LogEntry> committed) {
        List<String> problems = new ArrayList<>();
        ReferenceModel model = new ReferenceModel(simulation.maxEntries);
        List<Reply> expected = committed.stream().map(model::apply).toList();
        for (Simulation.Machine machine : simulation.machines.values()) {
            String difference = machine.replica == null || machine.replica.lastApplied() != committed.size()
                    ? null : model.difference(machine.replica.store().snapshot());
            if (difference != null) {
                problems.add("wrong state on node " + machine.id + ": " + difference);
            }
        }

        List<Operation> answered = new ArrayList<>();
        for (Operation operation : operations) {
            if (operation.result == null) {
                continue;
            }
            if (!isIn(committed, operation.answeredBy)) {
                problems.add("acknowledged but lost: " + operation);
                continue;
            }
            answered.add(operation);
            Reply reply = expected.get((int) operation.answeredBy.index() - 1);
            if (!sameReply(operation.result, reply)) {
                problems.add("wrong result, expected " + reply + ": " + operation);
            }
        }

        answered.sort(Comparator.comparingLong(operation -> operation.end));
        int next = 0;
        long highestEnded = 0;
        for (Operation operation : operations) { // sorted by start
            while (next < answered.size() && answered.get(next).end < operation.start) {
                highestEnded = Math.max(highestEnded, answered.get(next++).answeredBy.index());
            }
            for (LogEntry attempt : operation.attempts) {
                if (isIn(committed, attempt) && attempt.index() < highestEnded) {
                    problems.add("entry " + highestEnded + " had already ended before this started: " + operation);
                }
            }
        }
        return problems;
    }

    /** The text of an error is only for humans. */
    private static boolean sameReply(Reply actual, Reply expected) {
        return actual instanceof Reply.Error a && expected instanceof Reply.Error b
                ? a.code() == b.code() : actual.equals(expected);
    }
}
