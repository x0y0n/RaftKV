package raftkv.storage;

import java.io.IOException;
import java.nio.channels.FileChannel;

/** Gives the simulator access to the package-private constructor of {@link LogFile}. */
public final class SimLogFiles {

    private SimLogFiles() {}

    public static LogFile open(FileChannel channel) throws IOException {
        return new LogFile(channel);
    }
}
