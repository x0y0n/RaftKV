package raftkv.storage;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import raftkv.raft.LogEntry;
import raftkv.raft.LogRecord;

/** Converts records to bytes and back. */
final class RecordCodec {

    private static final int STATE = 1;
    private static final int ENTRY = 2;

    private RecordCodec() {}

    static byte[] encode(List<LogRecord> records) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        for (LogRecord record : records) {
            switch (record) {
                case LogRecord.State state -> {
                    out.writeByte(STATE);
                    out.writeLong(state.term());
                    out.writeInt(state.votedFor());
                }
                case LogRecord.Entry(LogEntry entry) -> {
                    byte[] command = entry.command().getBytes(StandardCharsets.UTF_8);
                    out.writeByte(ENTRY);
                    out.writeLong(entry.index());
                    out.writeLong(entry.term());
                    out.writeLong(entry.timestamp());
                    out.writeInt(command.length);
                    out.write(command);
                }
            }
        }
        return bytes.toByteArray();
    }

    /** The checksum was correct, so a problem here means that the file was written by a different program version. */
    static List<LogRecord> decode(byte[] payload) throws IOException {
        List<LogRecord> records = new ArrayList<>();
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));
        try {
            while (in.available() > 0) {
                int type = in.readByte();
                records.add(switch (type) {
                    case STATE -> new LogRecord.State(in.readLong(), in.readInt());
                    case ENTRY -> new LogRecord.Entry(
                            new LogEntry(in.readLong(), in.readLong(), in.readLong(), readText(in)));
                    default -> throw new CorruptLogException("unknown record type " + type);
                });
            }
        } catch (EOFException e) {
            throw new CorruptLogException("incomplete record in a valid frame");
        }
        return records;
    }

    private static String readText(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length < 0 || length > in.available()) {
            throw new CorruptLogException("invalid command length " + length);
        }
        return new String(in.readNBytes(length), StandardCharsets.UTF_8);
    }
}
