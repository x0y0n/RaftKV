package raftkv.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class LogTest {

    private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    private final Log log = new Log(3, new PrintStream(bytes, true, StandardCharsets.UTF_8));

    private String output() {
        return bytes.toString(StandardCharsets.UTF_8);
    }

    @Test
    void writesOneLineWithKeyValuePairs() {
        log.info("started", "port", 7001, "note", "two words");
        String line = output();
        assertTrue(line.matches("ts=\\S+Z level=INFO node=3 event=started port=7001 note=\"two words\"\\R"), line);
    }

    @Test
    void anErrorStaysOnOneLine() {
        log.error("failed", new IllegalStateException("first\nsecond"));
        assertEquals(1, output().lines().count());
        assertTrue(output().contains(
                "level=ERROR node=3 event=failed error=\"java.lang.IllegalStateException: first\\nsecond\" at="));
    }
}
