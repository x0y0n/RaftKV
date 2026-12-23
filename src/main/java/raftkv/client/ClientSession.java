package raftkv.client;

import java.util.List;
import java.util.Random;
import raftkv.protocol.ProtocolException;
import raftkv.protocol.Reply;
import raftkv.protocol.Request;
import raftkv.protocol.RequestParser;

/**
 * All decisions of a client, without sockets, threads or a clock. {@link KvClient} and the simulated clients of the
 * tests both use this class. Not thread-safe, and only one command at a time.
 *
 * <p>Every client has its own id and numbers its writes. If the outcome of a write is unknown, the client repeats it
 * with the same number, and the servers execute it only once. A repeated read needs no number: it changes no data.
 *
 * <p>After {@link #begin}, the caller sends {@link #line} to {@link #target} and reports what happened. As long as the
 * answer is null, it waits {@link #pauseMillis} and does the same again.
 */
public final class ClientSession {

    private static final int MIN_PAUSE_MILLIS = 20;
    private static final int MAX_PAUSE_MILLIS = 100;

    private final List<Integer> nodes;
    private final String clientId;
    private final long timeoutMillis;
    private final Random random;

    private long lastSeq;
    private int target;
    private String line;
    private long startMillis;
    /** An earlier attempt may have reached a leader. Then "not executed" would be a lie. */
    private boolean maybeExecuted;

    /** @param timeoutMillis how long to try. The last attempt may take a third longer. */
    public ClientSession(List<Integer> nodes, String clientId, long timeoutMillis, Random random) {
        this.nodes = nodes;
        this.clientId = clientId;
        this.timeoutMillis = timeoutMillis;
        this.random = random;
        this.target = nodes.getFirst();
    }

    /** Starts a command. Returns null, or the final reply if the command is invalid and must not be sent. */
    public String begin(String command, long nowMillis) {
        Request request;
        try {
            request = RequestParser.parse(command); // also makes sure that it is exactly one line
        } catch (ProtocolException e) {
            return new Reply.Error(e.code(), e.getMessage()).format();
        }
        boolean needsNumber = request.id() == null
                && (request instanceof Request.Put || request instanceof Request.Delete);
        line = needsNumber ? "@" + clientId + "/" + ++lastSeq + " " + command : command;
        startMillis = nowMillis;
        maybeExecuted = false;
        return null;
    }

    /** The node that gets the next attempt. */
    public int target() {
        return target;
    }

    /** What to send. It is the same for every attempt of a command. */
    public String line() {
        return line;
    }

    /** How long to wait for a reply. Leaves time to ask other nodes. */
    public long attemptTimeoutMillis() {
        return timeoutMillis / 3;
    }

    public long pauseMillis() {
        return random.nextInt(MIN_PAUSE_MILLIS, MAX_PAUSE_MILLIS);
    }

    /** No connection, so the command was not sent. Returns the final reply, or null to try again. */
    public String onUnreachable(long nowMillis) {
        String problem = "node " + target + " is not reachable";
        useNextNode();
        return giveUpIfTimeIsOver(problem, nowMillis);
    }

    /** The command was sent, but no complete reply came back. Returns the final reply, or null to try again. */
    public String onNoReply(long nowMillis) {
        String problem = "no reply from node " + target;
        maybeExecuted = true;
        useNextNode();
        return giveUpIfTimeIsOver(problem, nowMillis);
    }

    /** Returns the final reply, or null to try again. */
    public String onReply(String reply, long nowMillis) {
        String problem = "last reply: " + reply;
        if (reply.startsWith("REDIRECT ")) {
            int leader = Integer.parseInt(reply.substring("REDIRECT ".length()));
            if (!nodes.contains(leader)) {
                return maybeExecuted ? unknownOutcome(problem) : reply;
            }
            target = leader;
        } else if (reply.startsWith("ERR UNKNOWN_OUTCOME ")) {
            maybeExecuted = true;
            useNextNode();
        } else if (reply.startsWith("ERR NO_LEADER ")) {
            useNextNode();
        } else if (!reply.startsWith("ERR OVERLOADED ")) {
            return reply;
        }
        return giveUpIfTimeIsOver(problem, nowMillis);
    }

    private void useNextNode() {
        target = nodes.get((nodes.indexOf(target) + 1) % nodes.size());
    }

    private String giveUpIfTimeIsOver(String problem, long nowMillis) {
        if (nowMillis - startMillis < timeoutMillis) {
            return null;
        }
        return maybeExecuted ? unknownOutcome(problem) : "ERR NO_LEADER the command was not executed, " + problem;
    }

    private static String unknownOutcome(String problem) {
        return "ERR UNKNOWN_OUTCOME the command may or may not have been executed, " + problem;
    }
}
