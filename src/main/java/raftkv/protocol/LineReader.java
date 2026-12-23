package raftkv.protocol;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;

/**
 * Reads UTF-8 lines of limited size. {@code BufferedReader} is not suitable: it accepts lines of any
 * length, replaces invalid bytes silently and returns an incomplete last line as if it were complete.
 */
public final class LineReader {

    private final InputStream in;
    private final int maxBytes;

    public LineReader(InputStream in, int maxBytes) {
        this.in = new BufferedInputStream(in);
        this.maxBytes = maxBytes;
    }

    /**
     * Returns the next line without its line ending, or null at the end of the stream.
     *
     * @throws ProtocolException if the line is too long or not UTF-8. The next call reads the next line.
     */
    public String readLine() throws IOException, ProtocolException {
        ByteArrayOutputStream line = new ByteArrayOutputStream();
        boolean tooLong = false;
        for (int b = in.read(); b != '\n'; b = in.read()) {
            if (b < 0) {
                return null; // an incomplete line may be cut off, so it must not be executed
            }
            if (line.size() < maxBytes) {
                line.write(b);
            } else {
                tooLong = true;
            }
        }
        if (tooLong) {
            throw new ProtocolException(ErrorCode.TOO_LARGE, "line is longer than " + maxBytes + " bytes");
        }
        return decode(line.toByteArray());
    }

    private static String decode(byte[] bytes) throws ProtocolException {
        int length = bytes.length;
        if (length > 0 && bytes[length - 1] == '\r') {
            length--;
        }
        try {
            // A new decoder reports invalid bytes, new String(...) would replace them.
            return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes, 0, length)).toString();
        } catch (CharacterCodingException e) {
            throw new ProtocolException(ErrorCode.BAD_REQUEST, "line is not valid UTF-8");
        }
    }
}
