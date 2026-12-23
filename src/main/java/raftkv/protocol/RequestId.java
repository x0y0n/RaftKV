package raftkv.protocol;

/** Identifies one write of one client, so that a retry can be recognised. */
public record RequestId(String clientId, long seq) {}
