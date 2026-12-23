package raftkv.storage;

import java.io.IOException;

/** The log file is damaged in a way that a crash cannot explain. Continuing could lose acknowledged data. */
public final class CorruptLogException extends IOException {

    private static final long serialVersionUID = 1L;

    public CorruptLogException(String message) {
        super(message);
    }
}
