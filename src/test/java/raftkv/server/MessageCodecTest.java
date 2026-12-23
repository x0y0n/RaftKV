package raftkv.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import raftkv.raft.LogEntry;
import raftkv.raft.Message;

class MessageCodecTest {

    private static final List<Message> ALL_TYPES = List.of(
            new Message.RequestVote(1L << 40, 2, 3, 4),
            new Message.VoteReply(5, 6, true),
            new Message.VoteReply(5, 6, false),
            new Message.AppendEntries(7, 8, 0, 0, List.of(), 0),
            new Message.AppendEntries(7, 8, 9, 6, List.of(
                    new LogEntry(10, 6, 1_700_000_000_000L, "PUT a \"Grüße 😀\""), new LogEntry(11, 7, 0, "")), 5),
            new Message.AppendAccepted(9, 10, 11),
            new Message.AppendRejected(9, 10, 11, 12));

    private static byte[] encode(List<Message> messages) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        for (Message message : messages) {
            MessageCodec.write(out, message);
        }
        return bytes.toByteArray();
    }

    private static DataInputStream input(byte[] bytes) {
        return new DataInputStream(new ByteArrayInputStream(bytes));
    }

    @Test
    void readsWhatWasWritten() throws Exception {
        DataInputStream in = input(encode(ALL_TYPES));
        for (Message message : ALL_TYPES) {
            assertEquals(message, MessageCodec.read(in));
        }
        assertNull(MessageCodec.read(in), "clean end of the connection");
    }

    @Test
    void anIncompleteMessageIsAnError() throws Exception {
        for (Message message : ALL_TYPES) {
            byte[] bytes = encode(List.of(message));
            for (int length = 1; length < bytes.length; length++) {
                DataInputStream in = input(Arrays.copyOf(bytes, length));
                assertThrows(IOException.class, () -> MessageCodec.read(in));
            }
        }
    }

    @Test
    void anUnknownTypeIsAnError() {
        assertThrows(IOException.class, () -> MessageCodec.read(input(new byte[] {99, 0, 0, 0, 0})));
    }

    @Test
    void impossibleSizesAreRejectedBeforeMemoryIsUsed() throws Exception {
        for (int size : new int[] {-1, Integer.MAX_VALUE}) {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(bytes);
            MessageCodec.write(out, new Message.AppendEntries(7, 8, 9, 6, List.of(), 5));
            byte[] message = bytes.toByteArray();
            // The number of entries is the last field of a message without entries.
            java.nio.ByteBuffer.wrap(message).putInt(message.length - 4, size);
            IOException e = assertThrows(IOException.class, () -> MessageCodec.read(input(message)));
            assertEquals("invalid number of entries " + size, e.getMessage());
        }
    }
}
