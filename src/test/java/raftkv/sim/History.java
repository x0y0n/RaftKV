package raftkv.sim;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import raftkv.protocol.ErrorCode;
import raftkv.protocol.ProtocolException;
import raftkv.protocol.Reply;
import raftkv.protocol.Request;
import raftkv.protocol.RequestParser;
import raftkv.raft.LogEntry;
import raftkv.raft.RaftLog;

/**
 * Simulated clients and a record of what they saw. Each client sends one command at a time. Like the real client,
 * it tries again only if the command was definitely not accepted.
 */
final class History {

    /** One command from the first attempt to the end. */
    static final class Operation {
        final String line;
        final long start;
        long end = Long.MAX_VALUE; // never, as long as there is no result
        Reply result; // null if the outcome is unknown
        LogEntry entry; // null if no node accepted the command

        Operation(String line, long start) {
            this.line = line;
            this.start = start;
        }

        @Override
        public String toString() {
            return line + " [" + start + "-" + end + "] " + result + " " + entry;
        }
    }

    private static final int KEYS = 5;
    private static final int CLIENT_TIMEOUT = 2_000;

    private final Simulation simulation;
    private final long until;
    final List<Operation> operations = new ArrayList<>();

    History(Simulation simulation, int clients, long until) {
        this.simulation = simulation;
        this.until = until;
        for (int i = 0; i < clients; i++) {
            nextOperation(1 + i % simulation.machines.size());
        }
    }

    private void nextOperation(int target) {
        simulation.schedule(1 + simulation.random.nextInt(60), () -> {
            if (simulation.now() < until) {
                Operation operation = new Operation(randomCommand(), simulation.now());
                operations.add(operation);
                attempt(operation, target);
            }
        });
    }

    private String randomCommand() {
        String key = "k" + simulation.random.nextInt(KEYS);
        return switch (simulation.random.nextInt(5)) {
            case 0, 1 -> "PUT " + key + " v" + operations.size(); // every value is unique
            case 2 -> "DELETE " + key;
            default -> "GET " + key;
        };
    }

    private void attempt(Operation operation, int target) {
        Simulation.Machine machine = simulation.machines.get(target);
        if (machine.replica == null) {
            tryLater(operation); // connection refused, so nothing was accepted
            return;
        }
        RaftLog log = machine.raft().log();
        long lastIndex = log.lastIndex();
        boolean[] finished = {false};
        var future = simulation.request(target, operation.line);
        if (machine.replica != null && log.lastIndex() > lastIndex) {
            operation.entry = log.get(log.lastIndex());
        }
        future.thenAccept(reply -> {
            if (!finished[0]) {
                finished[0] = true;
                handle(operation, target, reply);
            }
        });
        simulation.schedule(CLIENT_TIMEOUT, () -> {
            if (!finished[0]) {
                finished[0] = true; // also covers a crash of the node: the outcome stays unknown
                nextOperation(randomNode());
            }
        });
    }

    private void handle(Operation operation, int target, Reply reply) {
        switch (reply) {
            case Reply.Redirect(int leader) -> simulation.schedule(1, () -> attempt(operation, leader));
            case Reply.Error(ErrorCode code, String message)
                    when code == ErrorCode.NO_LEADER || code == ErrorCode.OVERLOADED -> tryLater(operation);
            case Reply.Error error -> nextOperation(randomNode());
            default -> {
                operation.end = simulation.now();
                operation.result = reply;
                nextOperation(target);
            }
        }
    }

    private void tryLater(Operation operation) {
        simulation.schedule(20 + simulation.random.nextInt(100), () -> attempt(operation, randomNode()));
    }

    private int randomNode() {
        return 1 + simulation.random.nextInt(simulation.machines.size());
    }

    long acknowledged() {
        return operations.stream().filter(operation -> operation.result != null).count();
    }

    long unknown() {
        return operations.stream().filter(operation -> operation.result == null && operation.entry != null).count();
    }

    /**
     * Checks that the results are linearizable. The log already is one order of all commands, so it is enough to
     * check that this order fits: every result is what a simple map gives in log order, and a command that ended
     * before another one started also comes first in the log. Returns the problems.
     */
    List<String> check(List<LogEntry> committed) {
        List<String> problems = new ArrayList<>();
        List<Reply> expected = replay(committed);
        List<Operation> inLog = new ArrayList<>();
        for (Operation operation : operations) {
            boolean isInLog = operation.entry != null && operation.entry.index() <= committed.size()
                    && committed.get((int) operation.entry.index() - 1).equals(operation.entry);
            if (isInLog) {
                inLog.add(operation);
                Reply reply = expected.get((int) operation.entry.index() - 1);
                if (operation.result != null && !operation.result.equals(reply)) {
                    problems.add("wrong result, expected " + reply + ": " + operation);
                }
            } else if (operation.result != null) {
                problems.add("acknowledged but lost: " + operation);
            }
        }

        List<Operation> byEnd = inLog.stream().sorted(Comparator.comparingLong(o -> o.end)).toList();
        int next = 0;
        long highestEnded = 0;
        for (Operation operation : inLog) { // sorted by start
            while (next < byEnd.size() && byEnd.get(next).end < operation.start) {
                highestEnded = Math.max(highestEnded, byEnd.get(next++).entry.index());
            }
            if (operation.entry.index() < highestEnded) {
                problems.add("entry " + highestEnded + " had already ended before this started: " + operation);
            }
        }
        return problems;
    }

    /** A second, very simple implementation of the store. Position 0 is the result of entry 1. */
    private static List<Reply> replay(List<LogEntry> committed) {
        Map<String, String> data = new HashMap<>();
        List<Reply> replies = new ArrayList<>();
        for (LogEntry entry : committed) {
            replies.add(entry.command().isEmpty() ? null : switch (parse(entry.command())) {
                case Request.Put put -> {
                    data.put(put.key(), put.value());
                    yield new Reply.Ok();
                }
                case Request.Get get -> data.containsKey(get.key())
                        ? new Reply.Value(data.get(get.key())) : new Reply.NotFound();
                case Request.Delete delete -> data.remove(delete.key()) != null
                        ? new Reply.Deleted() : new Reply.NotFound();
                case Request.Status status -> throw new IllegalStateException("STATUS in the log");
            });
        }
        return replies;
    }

    private static Request parse(String line) {
        try {
            return RequestParser.parse(line);
        } catch (ProtocolException e) {
            throw new IllegalStateException(e);
        }
    }
}
