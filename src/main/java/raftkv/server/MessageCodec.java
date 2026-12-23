package raftkv.server;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import raftkv.protocol.RequestParser;
import raftkv.raft.LogEntry;
import raftkv.raft.Message;
import raftkv.raft.RaftNode;

/** Converts messages between nodes to bytes: a type byte, the term, the sender and then the other fields. */
final class MessageCodec {

    private static final int REQUEST_VOTE = 1;
    private static final int VOTE_REPLY = 2;
    private static final int APPEND_ENTRIES = 3;
    private static final int APPEND_ACCEPTED = 4;
    private static final int APPEND_REJECTED = 5;

    private MessageCodec() {}

    static void write(DataOutputStream out, Message message) throws IOException {
        out.writeByte(switch (message) {
            case Message.RequestVote m -> REQUEST_VOTE;
            case Message.VoteReply m -> VOTE_REPLY;
            case Message.AppendEntries m -> APPEND_ENTRIES;
            case Message.AppendAccepted m -> APPEND_ACCEPTED;
            case Message.AppendRejected m -> APPEND_REJECTED;
        });
        out.writeLong(message.term());
        out.writeInt(message.from());
        switch (message) {
            case Message.RequestVote request -> {
                out.writeLong(request.lastLogIndex());
                out.writeLong(request.lastLogTerm());
            }
            case Message.VoteReply reply -> out.writeBoolean(reply.granted());
            case Message.AppendEntries request -> {
                out.writeLong(request.prevLogIndex());
                out.writeLong(request.prevLogTerm());
                out.writeLong(request.leaderCommit());
                out.writeInt(request.entries().size());
                for (LogEntry entry : request.entries()) {
                    writeEntry(out, entry);
                }
            }
            case Message.AppendAccepted reply -> out.writeLong(reply.matchIndex());
            case Message.AppendRejected reply -> {
                out.writeLong(reply.prevLogIndex());
                out.writeLong(reply.lastLogIndex());
            }
        }
    }

    private static void writeEntry(DataOutputStream out, LogEntry entry) throws IOException {
        byte[] command = entry.command().getBytes(StandardCharsets.UTF_8);
        out.writeLong(entry.index());
        out.writeLong(entry.term());
        out.writeLong(entry.timestamp());
        out.writeInt(command.length);
        out.write(command);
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
            case APPEND_ENTRIES -> readAppendEntries(in, term, from);
            case APPEND_ACCEPTED -> new Message.AppendAccepted(term, from, in.readLong());
            case APPEND_REJECTED -> new Message.AppendRejected(term, from, in.readLong(), in.readLong());
            default -> throw new IOException("unknown message type " + type);
        };
    }

    private static Message readAppendEntries(DataInputStream in, long term, int from) throws IOException {
        long prevLogIndex = in.readLong();
        long prevLogTerm = in.readLong();
        long leaderCommit = in.readLong();
        int count = readSize(in, RaftNode.MAX_ENTRIES_PER_MESSAGE, "number of entries");
        List<LogEntry> entries = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            entries.add(new LogEntry(in.readLong(), in.readLong(), in.readLong(), readText(in)));
        }
        return new Message.AppendEntries(term, from, prevLogIndex, prevLogTerm, entries, leaderCommit);
    }

    private static String readText(DataInputStream in) throws IOException {
        byte[] bytes = new byte[readSize(in, RequestParser.MAX_LINE_BYTES, "command length")];
        in.readFully(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    /** Checks the size first, so that a damaged message cannot use up the memory. */
    private static int readSize(DataInputStream in, int max, String name) throws IOException {
        int size = in.readInt();
        if (size < 0 || size > max) {
            throw new IOException("invalid " + name + " " + size);
        }
        return size;
    }
}
