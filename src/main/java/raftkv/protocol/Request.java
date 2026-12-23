package raftkv.protocol;

/** A parsed client request. */
public sealed interface Request {

    /** The request as one line of text, without the line feed. {@link RequestParser#parse} is the inverse. */
    String format();

    /** Value of {@link Put#ttlSeconds} when the client sent none. Real TTLs start at 1. */
    long NO_TTL = 0;

    /** {@code id} is null if the client sent none. */
    record Put(RequestId id, String key, String value, long ttlSeconds) implements Request {
        @Override
        public String format() {
            String ttl = ttlSeconds == NO_TTL ? "" : " " + ttlSeconds;
            return prefix(id) + "PUT " + Tokens.quote(key) + " " + Tokens.quote(value) + ttl;
        }
    }

    record Get(String key) implements Request {
        @Override
        public String format() {
            return "GET " + Tokens.quote(key);
        }
    }

    /** {@code id} is null if the client sent none. */
    record Delete(RequestId id, String key) implements Request {
        @Override
        public String format() {
            return prefix(id) + "DELETE " + Tokens.quote(key);
        }
    }

    record Status() implements Request {
        @Override
        public String format() {
            return "STATUS";
        }
    }

    private static String prefix(RequestId id) {
        return id == null ? "" : "@" + id.clientId() + "/" + id.seq() + " ";
    }
}
