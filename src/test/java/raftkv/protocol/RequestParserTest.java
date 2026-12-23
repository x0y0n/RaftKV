package raftkv.protocol;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class RequestParserTest {

    @Test
    void parsesPut() throws Exception {
        assertEquals(new Request.Put(null, "a", "1", Request.NO_TTL), RequestParser.parse("PUT a 1"));
    }

    @Test
    void parsesPutWithTtl() throws Exception {
        assertEquals(new Request.Put(null, "a", "1", 60), RequestParser.parse("PUT a 1 60"));
    }

    @Test
    void parsesPutWithRequestId() throws Exception {
        assertEquals(
                new Request.Put(new RequestId("client-1", 7), "a", "1", Request.NO_TTL),
                RequestParser.parse("@client-1/7 PUT a 1"));
    }

    @Test
    void parsesGet() throws Exception {
        assertEquals(new Request.Get("a"), RequestParser.parse("GET a"));
    }

    @Test
    void parsesDelete() throws Exception {
        assertEquals(new Request.Delete(null, "a"), RequestParser.parse("DELETE a"));
        assertEquals(new Request.Delete(new RequestId("c", 1), "a"), RequestParser.parse("@c/1 DELETE a"));
    }

    @Test
    void parsesStatus() throws Exception {
        assertEquals(new Request.Status(), RequestParser.parse("STATUS"));
    }

    @Test
    void atSignIsOnlySpecialAtTheStart() throws Exception {
        assertEquals(new Request.Get("@c/1"), RequestParser.parse("GET @c/1"));
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "", "FOO", "get a", "PUT", "PUT a", "PUT a 1 60 extra", "PUT \"\" 1",
        "GET", "GET a b", "DELETE", "DELETE a b", "STATUS now",
        "PUT a 1 0", "PUT a 1 -5", "PUT a 1 +5", "PUT a 1 abc", "PUT a 1 315360001",
        "PUT a 1 99999999999999999999",
        "@c/1", "@c/1 GET a", "@c/1 STATUS",
        "@ PUT a 1", "@c PUT a 1", "@/1 PUT a 1", "@c/ PUT a 1", "@c/0 PUT a 1", "@c/x PUT a 1",
        "@c_d/1 PUT a 1", "@c/1/2 PUT a 1", "@c/9223372036854775808 PUT a 1",
    })
    void rejectsBadRequests(String line) {
        ProtocolException e = assertThrows(ProtocolException.class, () -> RequestParser.parse(line));
        assertEquals(ErrorCode.BAD_REQUEST, e.code());
    }

    @Test
    void acceptsValuesExactlyAtTheLimits() throws Exception {
        String key = "k".repeat(256);
        String value = "v".repeat(64 * 1024);
        String clientId = "c".repeat(64);
        assertEquals(
                new Request.Put(new RequestId(clientId, Long.MAX_VALUE), key, value, 315_360_000),
                RequestParser.parse("@" + clientId + "/" + Long.MAX_VALUE + " PUT " + key + " " + value + " 315360000"));
    }

    @Test
    void rejectsKeyAndValueOverTheLimit() {
        assertTooLarge("GET " + "k".repeat(257));
        assertTooLarge("PUT a " + "v".repeat(64 * 1024 + 1));
    }

    @Test
    void limitsCountUtf8BytesNotCharacters() throws Exception {
        RequestParser.parse("GET " + "ü".repeat(128));
        assertTooLarge("GET " + "ü".repeat(129));
    }

    @Test
    void rejectsClientIdOverTheLimit() {
        assertThrows(ProtocolException.class, () -> RequestParser.parse("@" + "c".repeat(65) + "/1 PUT a 1"));
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "PUT a 1", "PUT \"a b\" \"x\\ny\" 60", "@c-1/7 PUT a \"\"", "@c-1/7 PUT a 1 5",
        "GET a", "DELETE a", "@c-1/7 DELETE \"\\\"\"", "STATUS",
    })
    void formatAndParseAreInverse(String line) throws Exception {
        Request request = RequestParser.parse(line);
        assertEquals(request, RequestParser.parse(request.format()));
    }

    private static void assertTooLarge(String line) {
        ProtocolException e = assertThrows(ProtocolException.class, () -> RequestParser.parse(line));
        assertEquals(ErrorCode.TOO_LARGE, e.code());
    }
}
