package raftkv.check;

import raftkv.protocol.ProtocolException;
import raftkv.protocol.Request;
import raftkv.protocol.RequestParser;

/**
 * One command as its client saw it, from the first attempt to the final reply.
 *
 * @param end ignored if the outcome is unknown
 * @param reply the reply line of the client, or null if it is still waiting
 */
public record Operation(Request request, long start, long end, String reply) {

    public Operation(String command, long start, long end, String reply) {
        this(parse(command), start, end, reply);
    }

    private static Request parse(String command) {
        try {
            return RequestParser.parse(command);
        } catch (ProtocolException e) {
            throw new IllegalArgumentException(command, e);
        }
    }

    /** The command may have been executed at any time after its start, or never. */
    boolean isUnknown() {
        return reply == null || reply.startsWith("ERR UNKNOWN_OUTCOME ");
    }

    /** The client was told that the command was certainly not executed. */
    boolean isRefused() {
        return reply != null && reply.startsWith("ERR NO_LEADER ");
    }
}
