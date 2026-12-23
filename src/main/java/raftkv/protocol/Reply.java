package raftkv.protocol;

import java.util.Map;
import java.util.stream.Collectors;

/** An answer to a client. */
public sealed interface Reply {

    /** The reply as one line of text, without the line feed. */
    String format();

    record Ok() implements Reply {
        @Override
        public String format() {
            return "OK";
        }
    }

    record Value(String value) implements Reply {
        @Override
        public String format() {
            return "VALUE " + Tokens.quote(value);
        }
    }

    record Deleted() implements Reply {
        @Override
        public String format() {
            return "DELETED";
        }
    }

    record NotFound() implements Reply {
        @Override
        public String format() {
            return "NOT_FOUND";
        }
    }

    record Status(Map<String, Object> fields) implements Reply {
        @Override
        public String format() {
            return "STATUS " + fields.entrySet().stream()
                    .map(field -> field.getKey() + "=" + field.getValue())
                    .collect(Collectors.joining(" "));
        }
    }

    record Redirect(int leaderId) implements Reply {
        @Override
        public String format() {
            return "REDIRECT " + leaderId;
        }
    }

    record Error(ErrorCode code, String message) implements Reply {
        @Override
        public String format() {
            return "ERR " + code + " " + message;
        }
    }
}
