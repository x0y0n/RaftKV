package raftkv.sim;

import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.function.BooleanSupplier;
import raftkv.protocol.ProtocolException;
import raftkv.protocol.Reply;
import raftkv.protocol.RequestParser;
import raftkv.raft.LogRecord;
import raftkv.raft.Message;
import raftkv.raft.RaftNode;
import raftkv.server.DurabilityGate;
import raftkv.server.Log;
import raftkv.server.Replica;
import raftkv.storage.LogFile;
import raftkv.storage.SimLogFiles;

/**
 * Runs a whole cluster in one thread. Network, disks and time are simulated, everything else is the real code.
 * One random generator decides every delay and fault, so the same seed always gives the same run.
 */
final class Simulation {

    enum Crash {
        /** Everything that was not forced to disk is lost, completely or partly. */
        POWER_LOSS,
        /** Only the process dies. The cache of the operating system survives and is still readable. */
        PROCESS_KILL
    }

    /** Something that happens at a time. The number keeps the order of events at the same time. */
    private record Event(long time, long number, Runnable action) implements Comparable<Event> {
        @Override
        public int compareTo(Event other) {
            return time != other.time ? Long.compare(time, other.time) : Long.compare(number, other.number);
        }
    }

    /** One simulated machine. The disk survives a crash, the replica does not. */
    final class Machine {
        final int id;
        final SimDisk disk = new SimDisk();
        Replica replica; // null while the machine is down
        private LogFile logFile;
        private final Deque<DurabilityGate.Batch> toWrite = new ArrayDeque<>();
        private int restarts; // events of an earlier life must not reach the new one
        private long durableTerm;
        private int networkGroup;

        Machine(int id) {
            this.id = id;
        }

        RaftNode raft() {
            return replica.raft();
        }

        boolean isLeader() {
            return replica != null && raft().role() == RaftNode.Role.LEADER;
        }
    }

    private static final int TICK_MILLIS = 10;
    private static final long WALL_CLOCK_START = 1_700_000_000_000L;

    // Network and disk behaviour. Tests may change it at any time.
    double lossRate;
    double duplicateRate;
    int maxNetworkDelay = 5;
    int maxFsyncDelay = 5;
    /** How often the power fails in the middle of a write. Random crashes alone almost never hit this moment. */
    double powerLossDuringWriteRate;
    /** The disk reports "durable" before the fsync. This is a bug that the checks must find. */
    boolean lyingDisk;

    final Random random;
    final TreeMap<Integer, Machine> machines = new TreeMap<>();
    /** Everything that happened, to compare and to debug runs. */
    final List<String> trace = new ArrayList<>();
    /** Broken rules. Must stay empty. */
    final List<String> violations = new ArrayList<>();
    /** Messages in the order in which the nodes sent them, for directed tests. */
    final List<Sent> sent = new ArrayList<>();

    record Sent(int to, Message message) {}

    private final List<Integer> cluster = new ArrayList<>();
    private final PriorityQueue<Event> events = new PriorityQueue<>();
    private long eventCount;
    private long now;

    private final Map<Long, Integer> leaderOfTerm = new HashMap<>();
    private final Map<String, Integer> voteOfNodeInTerm = new HashMap<>();

    Simulation(long seed, int nodes) {
        random = new Random(seed);
        for (int id = 1; id <= nodes; id++) {
            cluster.add(id);
            machines.put(id, new Machine(id));
        }
    }

    // --- time

    long now() {
        return now;
    }

    void schedule(long delay, Runnable action) {
        events.add(new Event(now + delay, eventCount++, action));
    }

    void runFor(long millis) {
        long end = now + millis;
        while (!events.isEmpty() && events.peek().time() <= end) {
            step();
        }
        now = end;
    }

    /** Returns false if the condition did not become true in time. */
    boolean runUntil(BooleanSupplier condition, long maxMillis) {
        long end = now + maxMillis;
        while (!condition.getAsBoolean()) {
            if (events.isEmpty() || events.peek().time() > end) {
                return false;
            }
            step();
        }
        return true;
    }

    private void step() {
        Event event = events.remove();
        now = event.time();
        event.action().run();
        checkLeaders();
    }

    private void note(String text) {
        trace.add(now + " " + text);
    }

    // --- machines

    void startAll() {
        for (int id : cluster) {
            if (machines.get(id).replica == null) {
                start(id);
            }
        }
    }

    void start(int id) {
        start(id, new Random(random.nextLong()));
    }

    /** Starts a machine whose election timeouts come from the given generator. */
    void start(int id, Random timeouts) {
        Machine machine = machines.get(id);
        try {
            machine.logFile = SimLogFiles.open(machine.disk);
        } catch (IOException e) {
            violations.add(now + " node " + id + " cannot recover: " + e);
            return;
        }
        var recovered = machine.logFile.recovered();
        machine.durableTerm = recovered.term();
        note("start " + id + " term=" + recovered.term() + " vote=" + recovered.votedFor()
                + " entries=" + recovered.entries().size() + " truncated=" + recovered.truncatedBytes());
        Log noLog = new Log(id, new PrintStream(OutputStream.nullOutputStream()));
        machine.replica = new Replica(id, cluster, recovered, timeouts, environment(machine), noLog);
        tickForever(machine, machine.restarts, 0);
    }

    private void tickForever(Machine machine, int life, long delay) {
        schedule(delay, () -> {
            if (machine.restarts == life) {
                call(machine, life, machine.replica::tick);
                tickForever(machine, life, TICK_MILLIS);
            }
        });
    }

    void crash(int id, Crash kind) {
        Machine machine = machines.get(id);
        if (!machine.toWrite.isEmpty()) {
            // The crash hits in the middle of the running write: written, but not forced.
            machine.disk.failNextForce = true;
            try {
                machine.logFile.append(machine.toWrite.peek().records());
                throw new AssertionError("the fsync should have failed");
            } catch (IOException expected) {
                // continue with the crash
            }
        }
        if (kind == Crash.POWER_LOSS) {
            machine.disk.losePower(random);
        }
        note("crash " + id + " " + kind + " unfinished=" + machine.toWrite.size());
        machine.toWrite.clear();
        machine.replica = null;
        machine.restarts++;
    }

    /** Writes directly to the disk of a machine that is down, to give it a history. */
    void prepareDisk(int id, List<LogRecord> records) throws IOException {
        SimLogFiles.open(machines.get(id).disk).append(records);
    }

    interface ReplicaCall {
        void run() throws InterruptedException;
    }

    private void call(Machine machine, int life, ReplicaCall call) {
        if (machine.restarts != life || machine.replica == null) {
            return;
        }
        long term = machine.raft().term();
        RaftNode.Role role = machine.raft().role();
        try {
            call.run();
        } catch (RuntimeException | InterruptedException e) {
            violations.add(now + " node " + machine.id + " failed: " + e);
            crash(machine.id, Crash.PROCESS_KILL);
            return;
        }
        if (machine.raft().term() != term || machine.raft().role() != role) {
            note("node " + machine.id + " is " + machine.raft().role() + " in term " + machine.raft().term());
        }
    }

    private Replica.Environment environment(Machine machine) {
        int life = machine.restarts;
        return new Replica.Environment() {
            @Override
            public long monotonicMillis() {
                return now;
            }

            @Override
            public long wallClockMillis() {
                return WALL_CLOCK_START + now;
            }

            @Override
            public void write(DurabilityGate.Batch batch) {
                machine.toWrite.add(batch);
                if (machine.toWrite.size() == 1) {
                    writeNext(machine, life);
                }
                if (lyingDisk) {
                    schedule(0, () -> call(machine, life, () -> machine.replica.batchDurable(batch.number())));
                }
                if (random.nextDouble() < powerLossDuringWriteRate) {
                    schedule(0, () -> {
                        if (machine.restarts == life) {
                            crashAndRestart(machine.id, Crash.POWER_LOSS);
                        }
                    });
                }
            }

            @Override
            public void send(int to, Message message) {
                checkSent(machine, to, message);
                sent.add(new Sent(to, message));
                transmit(machine.id, to, message);
            }
        };
    }

    private void writeNext(Machine machine, int life) {
        schedule(1 + random.nextInt(maxFsyncDelay), () -> {
            if (machine.restarts != life) {
                return;
            }
            DurabilityGate.Batch batch = machine.toWrite.peek();
            try {
                machine.logFile.append(batch.records());
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
            machine.toWrite.remove();
            for (LogRecord record : batch.records()) {
                if (record instanceof LogRecord.State state) {
                    machine.durableTerm = state.term();
                }
            }
            note("durable " + machine.id + " " + batch);
            if (!machine.toWrite.isEmpty()) {
                writeNext(machine, life);
            }
            if (!lyingDisk) {
                call(machine, life, () -> machine.replica.batchDurable(batch.number()));
            }
        });
    }

    // --- network

    /** Machines can only talk to machines with the same group number. */
    void isolate(int id) {
        machines.get(id).networkGroup = id;
        note("isolate " + id);
    }

    void healNetwork() {
        machines.values().forEach(machine -> machine.networkGroup = 0);
        note("heal network");
    }

    private boolean connected(int from, int to) {
        return machines.get(from).networkGroup == machines.get(to).networkGroup;
    }

    private void transmit(int from, int to, Message message) {
        int copies = random.nextDouble() < duplicateRate ? 2 : 1;
        for (int i = 0; i < copies; i++) {
            if (random.nextDouble() < lossRate) {
                note("lost " + from + "->" + to + " " + message);
            } else {
                // Independent delays also change the order of messages.
                schedule(1 + random.nextInt(maxNetworkDelay), () -> {
                    if (connected(from, to)) {
                        deliver(to, message);
                    }
                });
            }
        }
    }

    /** Hands a message to a machine now. Directed tests also use this to play the role of another node. */
    void deliver(int to, Message message) {
        Machine machine = machines.get(to);
        if (machine.replica != null) {
            note("deliver " + to + " " + message);
            call(machine, machine.restarts, () -> machine.replica.receive(message));
        }
    }

    // --- clients

    /** Sends a request to a machine that is running. */
    CompletableFuture<Reply> request(int to, String line) {
        Machine machine = machines.get(to);
        CompletableFuture<Reply> reply = new CompletableFuture<>();
        call(machine, machine.restarts, () -> {
            try {
                machine.replica.request(RequestParser.parse(line), reply);
            } catch (ProtocolException e) {
                throw new IllegalArgumentException(e);
            }
        });
        return reply;
    }

    // --- random faults

    /** Lets random faults happen until the given time. Every machine that goes down also comes back. */
    void scheduleRandomFaults(long until) {
        long delay = 100 + random.nextInt(1_500);
        if (now + delay >= until) {
            return;
        }
        schedule(delay, () -> {
            int id = 1 + random.nextInt(cluster.size());
            switch (random.nextInt(4)) {
                case 0 -> crashAndRestart(id, Crash.POWER_LOSS);
                case 1 -> crashAndRestart(id, Crash.PROCESS_KILL);
                case 2 -> isolate(id);
                default -> healNetwork();
            }
            scheduleRandomFaults(until);
        });
    }

    private void crashAndRestart(int id, Crash kind) {
        if (machines.get(id).replica != null) {
            crash(id, kind);
            schedule(random.nextInt(2_000), () -> start(id));
        }
    }

    /** Ends all faults. Machines that are down come back at their planned time. */
    void stopFaults() {
        lossRate = 0;
        duplicateRate = 0;
        powerLossDuringWriteRate = 0;
        healNetwork();
    }

    // --- rules that must always hold

    private void checkLeaders() {
        for (Machine machine : machines.values()) {
            if (machine.isLeader()) {
                long term = machine.raft().term();
                Integer other = leaderOfTerm.putIfAbsent(term, machine.id);
                if (other != null && other != machine.id) {
                    violate("two leaders in term " + term + ": " + other + " and " + machine.id);
                }
            }
        }
    }

    private void checkSent(Machine machine, int to, Message message) {
        if (message.term() > machine.durableTerm) {
            violate("node " + machine.id + " revealed term " + message.term() + " before it was on disk");
        }
        if (message instanceof Message.RequestVote) {
            checkVote(machine.id, message.term(), machine.id);
        } else if (message instanceof Message.VoteReply reply && reply.granted()) {
            checkVote(machine.id, message.term(), to);
        }
    }

    private void checkVote(int voter, long term, int candidate) {
        Integer other = voteOfNodeInTerm.putIfAbsent(voter + " in " + term, candidate);
        if (other != null && other != candidate) {
            violate("node " + voter + " voted twice in term " + term + ": for " + other + " and " + candidate);
        }
    }

    private void violate(String text) {
        String violation = now + " " + text;
        if (violations.isEmpty() || !violations.getLast().endsWith(text)) {
            violations.add(violation);
            note("VIOLATION " + text);
        }
    }

    // --- views for tests

    /** The only leader that all running machines agree on, or null. */
    Machine agreedLeader() {
        Machine leader = null;
        for (Machine machine : machines.values()) {
            if (machine.isLeader()) {
                if (leader != null) {
                    return null;
                }
                leader = machine;
            }
        }
        if (leader == null) {
            return null;
        }
        for (Machine machine : machines.values()) {
            if (machine.replica != null && (machine.raft().term() != leader.raft().term()
                    || machine.raft().leaderId() != leader.id)) {
                return null;
            }
        }
        return leader;
    }

    int leadersElected() {
        return leaderOfTerm.size();
    }
}
