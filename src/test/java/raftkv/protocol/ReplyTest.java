package raftkv.protocol;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class ReplyTest {

    @Test
    void formatsSimpleReplies() {
        assertEquals("OK", new Reply.Ok().format());
        assertEquals("DELETED", new Reply.Deleted().format());
        assertEquals("NOT_FOUND", new Reply.NotFound().format());
        assertEquals("REDIRECT 2", new Reply.Redirect(2).format());
    }

    @Test
    void valueIsAlwaysQuoted() {
        assertEquals("VALUE \"1\"", new Reply.Value("1").format());
        assertEquals("VALUE \"a\\nb\"", new Reply.Value("a\nb").format());
    }

    @Test
    void statusKeepsTheFieldOrder() {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("id", 1);
        fields.put("keys", 20);
        assertEquals("STATUS id=1 keys=20", new Reply.Status(fields).format());
    }

    @ParameterizedTest
    @EnumSource(ErrorCode.class)
    void formatsEveryErrorCode(ErrorCode code) {
        assertEquals("ERR " + code + " some text", new Reply.Error(code, "some text").format());
    }
}
