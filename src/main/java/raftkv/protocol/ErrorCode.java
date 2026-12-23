package raftkv.protocol;

/** Machine-readable reason in an {@code ERR} reply. */
public enum ErrorCode {
    /** Syntax error. Not executed. */
    BAD_REQUEST,
    /** A size limit was exceeded. Not executed. */
    TOO_LARGE,
    /** No leader is known right now. Not executed. */
    NO_LEADER,
    /** The node cannot accept more work right now. Not executed. */
    OVERLOADED,
    /** The client already used a higher sequence number. Not executed by this request. */
    STALE_SEQUENCE,
    /** The client already used this sequence number for a different command. Not executed. */
    SEQUENCE_REUSED,
    /** The request may or may not have been executed. */
    UNKNOWN_OUTCOME
}
