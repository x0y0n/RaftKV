package raftkv.protocol;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.regex.Pattern;

/** Turns one line of text into a {@link Request} and enforces the size limits. */
public final class RequestParser {

    public static final int MAX_KEY_BYTES = 256;
    public static final int MAX_VALUE_BYTES = 64 * 1024;
    /** A value in which every byte is escaped, plus 1 KiB for everything else. */
    public static final int MAX_LINE_BYTES = 2 * MAX_VALUE_BYTES + 1024;
    public static final long MAX_TTL_SECONDS = 315_360_000; // 10 years

    private static final Pattern CLIENT_ID = Pattern.compile("[A-Za-z0-9-]{1,64}");
    private static final Pattern DIGITS = Pattern.compile("[0-9]+");

    private RequestParser() {}

    public static Request parse(String line) throws ProtocolException {
        List<String> tokens = Tokens.split(line);
        RequestId id = null;
        if (!tokens.isEmpty() && tokens.get(0).startsWith("@")) {
            id = parseId(tokens.get(0));
            tokens = tokens.subList(1, tokens.size());
        }
        if (tokens.isEmpty()) {
            throw bad("missing command");
        }
        String command = tokens.get(0);
        List<String> args = tokens.subList(1, tokens.size());
        return switch (command) {
            case "PUT" -> parsePut(id, args);
            case "DELETE" -> {
                requireArgs(args.size() == 1, "[@clientId/seq] DELETE key");
                yield new Request.Delete(id, key(args.get(0)));
            }
            case "GET" -> {
                requireArgs(args.size() == 1 && id == null, "GET key");
                yield new Request.Get(key(args.get(0)));
            }
            case "STATUS" -> {
                requireArgs(args.isEmpty() && id == null, "STATUS");
                yield new Request.Status();
            }
            default -> throw bad("unknown command, expected PUT, GET, DELETE or STATUS");
        };
    }

    private static Request parsePut(RequestId id, List<String> args) throws ProtocolException {
        requireArgs(args.size() == 2 || args.size() == 3, "[@clientId/seq] PUT key value [ttlSeconds]");
        long ttl = args.size() == 3 ? number(args.get(2), MAX_TTL_SECONDS, "ttlSeconds") : Request.NO_TTL;
        return new Request.Put(id, key(args.get(0)), value(args.get(1)), ttl);
    }

    private static RequestId parseId(String token) throws ProtocolException {
        int slash = token.indexOf('/');
        if (slash < 0 || !CLIENT_ID.matcher(token.substring(1, slash)).matches()) {
            throw bad("expected @clientId/seq, clientId is 1 to 64 letters, digits or -");
        }
        return new RequestId(token.substring(1, slash), number(token.substring(slash + 1), Long.MAX_VALUE, "seq"));
    }

    private static String key(String text) throws ProtocolException {
        if (text.isEmpty()) {
            throw bad("key must not be empty");
        }
        return limited(text, MAX_KEY_BYTES, "key");
    }

    private static String value(String text) throws ProtocolException {
        return limited(text, MAX_VALUE_BYTES, "value");
    }

    private static String limited(String text, int maxBytes, String name) throws ProtocolException {
        if (text.getBytes(StandardCharsets.UTF_8).length > maxBytes) {
            throw new ProtocolException(ErrorCode.TOO_LARGE, name + " is larger than " + maxBytes + " bytes");
        }
        return text;
    }

    private static long number(String text, long max, String name) throws ProtocolException {
        if (DIGITS.matcher(text).matches()) {
            try {
                long number = Long.parseLong(text);
                if (number >= 1 && number <= max) {
                    return number;
                }
            } catch (NumberFormatException tooBigForLong) {
                // reported below like every other number out of range
            }
        }
        throw bad(name + " must be a number from 1 to " + max);
    }

    private static void requireArgs(boolean valid, String usage) throws ProtocolException {
        if (!valid) {
            throw bad("usage: " + usage);
        }
    }

    private static ProtocolException bad(String message) {
        return new ProtocolException(ErrorCode.BAD_REQUEST, message);
    }
}
