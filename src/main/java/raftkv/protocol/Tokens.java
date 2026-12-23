package raftkv.protocol;

import java.util.ArrayList;
import java.util.List;

/** Splits a line into tokens and quotes text so that it survives as one token. */
public final class Tokens {

    private Tokens() {}

    public static List<String> split(String line) throws ProtocolException {
        List<String> tokens = new ArrayList<>();
        int pos = 0;
        while (true) {
            while (pos < line.length() && line.charAt(pos) == ' ') {
                pos++;
            }
            if (pos == line.length()) {
                return tokens;
            }
            StringBuilder token = new StringBuilder();
            pos = line.charAt(pos) == '"' ? readQuoted(line, pos, token) : readBare(line, pos, token);
            tokens.add(token.toString());
        }
    }

    /** Appends the token starting at {@code pos} to {@code out} and returns the position after it. */
    private static int readBare(String line, int pos, StringBuilder out) throws ProtocolException {
        while (pos < line.length() && line.charAt(pos) != ' ') {
            char c = line.charAt(pos);
            if (!isBareChar(c)) {
                throw bad("quotes, backslashes and control characters need a quoted token");
            }
            out.append(c);
            pos++;
        }
        return pos;
    }

    /** Like {@link #readBare}, but {@code pos} points to the opening quote. */
    private static int readQuoted(String line, int pos, StringBuilder out) throws ProtocolException {
        pos++;
        while (pos < line.length()) {
            char c = line.charAt(pos++);
            if (c == '"') {
                if (pos < line.length() && line.charAt(pos) != ' ') {
                    throw bad("expected a space after the closing quote");
                }
                return pos;
            }
            if (c == '\n') {
                throw bad("a line feed must be written as \\n"); // a client could send half a command otherwise
            }
            if (c != '\\') {
                out.append(c);
            } else if (pos < line.length()) {
                out.append(unescape(line.charAt(pos++)));
            }
        }
        throw bad("missing closing quote");
    }

    private static char unescape(char c) throws ProtocolException {
        return switch (c) {
            case '"', '\\' -> c;
            case 'n' -> '\n';
            case 'r' -> '\r';
            default -> throw bad("unknown escape, allowed are \\\" \\\\ \\n \\r");
        };
    }

    public static String quote(String text) {
        StringBuilder out = new StringBuilder(text.length() + 2).append('"');
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            switch (c) {
                case '"', '\\' -> out.append('\\').append(c);
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                default -> out.append(c);
            }
        }
        return out.append('"').toString();
    }

    public static String quoteIfNeeded(String text) {
        boolean bare = !text.isEmpty() && text.chars().allMatch(c -> isBareChar((char) c));
        return bare ? text : quote(text);
    }

    private static boolean isBareChar(char c) {
        return c != ' ' && c != '"' && c != '\\' && !Character.isISOControl(c);
    }

    private static ProtocolException bad(String message) {
        return new ProtocolException(ErrorCode.BAD_REQUEST, message);
    }
}
