package raftkv.protocol;

/** A parsed client request. */
public sealed interface Request {

    /** Value of {@link Put#ttlSeconds} when the client sent none. Real TTLs start at 1. */
    long NO_TTL = 0;

    /** {@code id} is null if the client sent none. */
    record Put(RequestId id, String key, String value, long ttlSeconds) implements Request {}

    record Get(String key) implements Request {}

    /** {@code id} is null if the client sent none. */
    record Delete(RequestId id, String key) implements Request {}

    record Status() implements Request {}
}
