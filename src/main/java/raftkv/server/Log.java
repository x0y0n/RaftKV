package raftkv.server;

import java.io.PrintStream;
import java.time.Instant;
import raftkv.protocol.Tokens;

/** Structured log: one event per line as {@code key=value} pairs. */
public final class Log {

    private final int nodeId;
    private final PrintStream out;

    public Log(int nodeId) {
        this(nodeId, System.out);
    }

    public Log(int nodeId, PrintStream out) {
        this.nodeId = nodeId;
        this.out = out;
    }

    /** {@code fields} alternates between names and values. */
    public void info(String event, Object... fields) {
        write("INFO", event, fields);
    }

    public void error(String event, Throwable error) {
        StackTraceElement[] trace = error.getStackTrace();
        write("ERROR", event, "error", error, "at", trace.length == 0 ? "unknown" : trace[0]);
    }

    private void write(String level, String event, Object... fields) {
        StringBuilder line = new StringBuilder("ts=").append(Instant.now())
                .append(" level=").append(level)
                .append(" node=").append(nodeId)
                .append(" event=").append(event);
        for (int i = 0; i < fields.length; i += 2) {
            line.append(' ').append(fields[i]).append('=')
                    .append(Tokens.quoteIfNeeded(String.valueOf(fields[i + 1])));
        }
        out.println(line);
    }
}
