package raftkv.sim;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import raftkv.client.ClientSession;
import raftkv.protocol.Reply;
import raftkv.raft.LogEntry;
import raftkv.raft.RaftLog;

/**
 * Simulated clients and a record of what they saw. {@link ClientSession}, the class of the real client, makes all their
 * decisions. This class only carries them out on the simulated network.
 */
final class History {

    /** What the clients send. */
    enum Commands {
        /** Everything, also TTLs and wrong sequence numbers. */
        ALL(8),
        /** Few keys without TTL, as {@link raftkv.check.LinearizabilityChecker} needs it. */
        WITHOUT_TTL(3);

        private final int keys;

        Commands(int keys) {
            this.keys = keys;
        }
    }

    /** One command from the first attempt to the end. */
    static final class Operation {
        final String line;
        final long start;
        long end;
        String reply; // null while the client is still trying
        LogEntry answeredBy; // the attempt that gave the reply
        final List<LogEntry> attempts = new ArrayList<>(); // only those that a leader accepted

        Operation(String line, long start) {
            this.line = line;
            this.start = start;
        }

        boolean isAnswered() {
            return reply != null && !reply.startsWith("ERR UNKNOWN_OUTCOME ") && !isRefused();
        }

        /** The client was told that the command was not executed. */
        boolean isRefused() {
            return reply != null && reply.startsWith("ERR NO_LEADER ");
        }

        @Override
        public String toString() {
            return line + " [" + start + "-" + end + "] " + reply + " " + attempts;
        }
    }

    private static final class Client {
        String id;
        ClientSession session;
        long lastSeq;
    }

    private final Simulation simulation;
    private final Random random;
    private final Commands commands;
    private final long timeoutMillis;
    private final long until;
    final List<Operation> operations = new ArrayList<>();
    private int clientCount;

    /** @param timeoutMillis how long a client tries before it gives up */
    History(Simulation simulation, int clients, Commands commands, long timeoutMillis, long until) {
        this.simulation = simulation;
        this.random = simulation.random;
        this.commands = commands;
        this.timeoutMillis = timeoutMillis;
        this.until = until;
        for (int i = 0; i < clients; i++) {
            Client client = new Client();
            startNewProcess(client);
            nextOperation(client);
        }
    }

    private void startNewProcess(Client client) {
        client.id = "c" + ++clientCount;
        client.session = new ClientSession(
                List.copyOf(simulation.machines.keySet()), client.id, timeoutMillis, random);
        client.lastSeq = 0;
    }

    private void nextOperation(Client client) {
        simulation.schedule(1 + random.nextInt(60), () -> {
            if (simulation.now() < until) {
                if (random.nextInt(100) == 0) {
                    startNewProcess(client);
                }
                String command = randomCommand(client);
                String invalid = client.session.begin(command, simulation.now());
                if (invalid != null) {
                    throw new IllegalStateException(invalid);
                }
                String line = client.session.line();
                if (!line.equals(command)) {
                    client.lastSeq++; // the session added a number
                }
                Operation operation = new Operation(line, simulation.now());
                operations.add(operation);
                attempt(client, operation);
            }
        });
    }

    private String randomCommand(Client client) {
        String key = "k" + random.nextInt(commands.keys);
        String put = "PUT " + key + " v" + operations.size(); // every value is unique
        int choice = random.nextInt(20);
        if (commands == Commands.ALL) {
            if (choice < 4) {
                return put + " " + (1 + random.nextInt(4));
            }
            if (choice == 4 && client.lastSeq > 1) {
                return "@" + client.id + "/" + (client.lastSeq - 1) + " " + put; // an old number
            }
            if (choice == 5 && client.lastSeq > 0) {
                return "@" + client.id + "/" + client.lastSeq + " " + put; // a number for a second command
            }
        }
        return choice < 10 ? put : choice < 13 ? "DELETE " + key : "GET " + key;
    }

    private void attempt(Client client, Operation operation) {
        int target = client.session.target();
        Simulation.Machine machine = simulation.machines.get(target);
        if (machine.replica == null) {
            afterAttempt(client, operation, null, client.session.onUnreachable(simulation.now()));
            return;
        }
        RaftLog log = machine.raft().log();
        long lastIndex = log.lastIndex();
        boolean[] finished = {false};
        var future = simulation.request(target, client.session.line());
        LogEntry entry = machine.replica != null && log.lastIndex() > lastIndex ? log.get(log.lastIndex()) : null;
        if (entry != null) {
            operation.attempts.add(entry);
        }
        future.thenAccept(reply -> {
            if (!finished[0]) {
                finished[0] = true;
                afterAttempt(client, operation, entry, client.session.onReply(reply.format(), simulation.now()));
            }
        });
        // Without a reply, the client waits until its timeout, also if the node has crashed.
        simulation.schedule(client.session.attemptTimeoutMillis(), () -> {
            if (!finished[0]) {
                finished[0] = true;
                afterAttempt(client, operation, entry, client.session.onNoReply(simulation.now()));
            }
        });
    }

    private void afterAttempt(Client client, Operation operation, LogEntry entry, String finalReply) {
        if (finalReply == null) {
            simulation.schedule(client.session.pauseMillis(), () -> attempt(client, operation));
            return;
        }
        operation.end = simulation.now();
        operation.reply = finalReply;
        operation.answeredBy = entry;
        nextOperation(client);
    }

    /** The history as the clients saw it, for the checker that knows nothing about the log. */
    List<raftkv.check.Operation> seenByClients() {
        return operations.stream()
                .map(operation -> new raftkv.check.Operation(
                        operation.line, operation.start, operation.end, operation.reply))
                .toList();
    }

    long acknowledged() {
        return operations.stream().filter(Operation::isAnswered).count();
    }

    long unknown() {
        return operations.stream().filter(operation -> !operation.isAnswered() && !operation.isRefused()).count();
    }

    long wrongNumbers() {
        return operations.stream().filter(operation -> operation.isAnswered() && operation.reply.startsWith("ERR "))
                .count();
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
            if (operation.isRefused() && operation.attempts.stream().anyMatch(entry -> isIn(committed, entry))) {
                problems.add("reported as not executed, but executed: " + operation);
            }
            if (!operation.isAnswered()) {
                continue;
            }
            if (!isIn(committed, operation.answeredBy)) {
                problems.add("acknowledged but lost: " + operation);
                continue;
            }
            answered.add(operation);
            Reply reply = expected.get((int) operation.answeredBy.index() - 1);
            if (!sameReply(operation.reply, reply.format())) {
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

    /** The text of an error is only for humans, so only {@code ERR CODE} must be the same. */
    private static boolean sameReply(String actual, String expected) {
        return actual.startsWith("ERR ") ? actual.split(" ")[1].equals(expected.split(" ")[1]) : actual.equals(expected);
    }
}
