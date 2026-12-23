package raftkv.server;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import raftkv.raft.Message;

/** Converts messages between nodes to bytes: a type byte, the term, the sender and then the other fields. */
final class MessageCodec {

    private static final int REQUEST_VOTE = 1;
    private static final int VOTE_REPLY = 2;
    private static final int APPEND_ENTRIES = 3;
    private static final int APPEND_REPLY = 4;

    private MessageCodec() {}

    static void write(DataOutputStream out, Message message) throws IOException {
        out.writeByte(switch (message) {
            case Message.RequestVote m -> REQUEST_VOTE;
            case Message.VoteReply m -> VOTE_REPLY;
            case Message.AppendEntries m -> APPEND_ENTRIES;
            case Message.AppendReply m -> APPEND_REPLY;
        });
        out.writeLong(message.term());
        out.writeInt(message.from());
        switch (message) {
            case Message.RequestVote request -> {
                out.writeLong(request.lastLogIndex());
                out.writeLong(request.lastLogTerm());
            }
            case Message.VoteReply reply -> out.writeBoolean(reply.granted());
            case Message.AppendEntries m -> { }
            case Message.AppendReply m -> { }
        }
    }

    /** Returns null if the connection ended between two messages. */
    static Message read(DataInputStream in) throws IOException {
        int type = in.read();
        if (type < 0) {
            return null;
        }
        long term = in.readLong();
        int from = in.readInt();
        return switch (type) {
            case REQUEST_VOTE -> new Message.RequestVote(term, from, in.readLong(), in.readLong());
            case VOTE_REPLY -> new Message.VoteReply(term, from, in.readBoolean());
            case APPEND_ENTRIES -> new Message.AppendEntries(term, from);
            case APPEND_REPLY -> new Message.AppendReply(term, from);
            default -> throw new IOException("unknown message type " + type);
        };
    }
}
