package raftkv.protocol;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class LineReaderTest {

    private static LineReader reader(byte[] bytes, int maxBytes) {
        return new LineReader(new ByteArrayInputStream(bytes), maxBytes);
    }

    private static LineReader reader(String text, int maxBytes) {
        return reader(text.getBytes(StandardCharsets.UTF_8), maxBytes);
    }

    @Test
    void readsLinesUntilTheEnd() throws Exception {
        LineReader lines = reader("one\ntwo\r\n\n", 100);
        assertEquals("one", lines.readLine());
        assertEquals("two", lines.readLine());
        assertEquals("", lines.readLine());
        assertNull(lines.readLine());
    }

    @Test
    void dropsAnIncompleteLastLine() throws Exception {
        LineReader lines = reader("GET a\nPUT a 10", 100);
        assertEquals("GET a", lines.readLine());
        assertNull(lines.readLine());
    }

    @Test
    void onlyTheCarriageReturnBeforeTheLineFeedIsRemoved() throws Exception {
        assertEquals("a\rb\r", reader("a\rb\r\r\n", 100).readLine());
    }

    @Test
    void acceptsALineExactlyAtTheLimit() throws Exception {
        assertEquals("12345", reader("12345\n", 5).readLine());
    }

    @Test
    void skipsAnOverlongLineAndContinuesWithTheNext() throws Exception {
        LineReader lines = reader("123456\nnext\n", 5);
        ProtocolException e = assertThrows(ProtocolException.class, lines::readLine);
        assertEquals(ErrorCode.TOO_LARGE, e.code());
        assertEquals("next", lines.readLine());
    }

    @Test
    void rejectsInvalidUtf8AndContinuesWithTheNext() throws Exception {
        LineReader lines = reader(new byte[] {'a', (byte) 0xFF, '\n', 'b', '\n'}, 100);
        ProtocolException e = assertThrows(ProtocolException.class, lines::readLine);
        assertEquals(ErrorCode.BAD_REQUEST, e.code());
        assertEquals("b", lines.readLine());
    }
}
