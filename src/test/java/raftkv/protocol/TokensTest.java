package raftkv.protocol;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TokensTest {

    @Test
    void splitsBareTokensAtSpaces() throws Exception {
        assertEquals(List.of("PUT", "a", "1"), Tokens.split("PUT a 1"));
    }

    @Test
    void ignoresExtraSpaces() throws Exception {
        assertEquals(List.of("GET", "a"), Tokens.split("  GET   a  "));
    }

    @Test
    void emptyLineHasNoTokens() throws Exception {
        assertEquals(List.of(), Tokens.split(""));
        assertEquals(List.of(), Tokens.split("   "));
    }

    @Test
    void quotedTokenMayContainSpaces() throws Exception {
        assertEquals(List.of("PUT", "a", "hello world"), Tokens.split("PUT a \"hello world\""));
    }

    @Test
    void quotedTokenMayBeEmpty() throws Exception {
        assertEquals(List.of("PUT", "a", ""), Tokens.split("PUT a \"\""));
    }

    @Test
    void decodesAllEscapes() throws Exception {
        assertEquals(List.of("a\"b\\c\nd\re"), Tokens.split("\"a\\\"b\\\\c\\nd\\re\""));
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "\"open",          // no closing quote
        "\"open\\",        // ends inside an escape
        "\"a\\tb\"",       // unknown escape
        "\"a\"b",          // text directly after the closing quote
        "\"a\"\"b\"",      // two quoted tokens without a space
        "a\"b",            // quote inside a bare token
        "a\\b",            // backslash inside a bare token
        "a\tb",            // control character inside a bare token
        "\"a\nb\"",       // a real line feed, it would end the line
    })
    void rejectsMalformedTokens(String line) {
        ProtocolException e = assertThrows(ProtocolException.class, () -> Tokens.split(line));
        assertEquals(ErrorCode.BAD_REQUEST, e.code());
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "plain", "two words", "\"", "\\", "\\n", "a\nb\r\n", "tab\there", "Grüße 😀"})
    void quoteAndSplitAreInverse(String text) throws Exception {
        assertEquals(List.of(text), Tokens.split(Tokens.quote(text)));
        assertEquals(List.of(text), Tokens.split(Tokens.quoteIfNeeded(text)));
    }

    @Test
    void quotedTextStaysOnOneLine() {
        assertEquals("\"a\\nb\\rc\"", Tokens.quote("a\nb\rc"));
    }

    @Test
    void quotesOnlyWhenNeeded() {
        assertEquals("abc", Tokens.quoteIfNeeded("abc"));
        assertEquals("\"a b\"", Tokens.quoteIfNeeded("a b"));
        assertEquals("\"\"", Tokens.quoteIfNeeded(""));
    }
}
