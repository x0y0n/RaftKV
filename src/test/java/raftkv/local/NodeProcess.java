package raftkv.local;

import java.io.IOException;
import raftkv.Main;

/** A normal node that also ends when the process that started it ends, even if that one is killed. */
final class NodeProcess {

    private NodeProcess() {}

    public static void main(String[] args) {
        Thread.ofPlatform().daemon().start(() -> {
            try {
                System.in.read(); // nobody writes, so this returns when the other end of the pipe is gone
            } catch (IOException pipeBroken) {
                // the same
            }
            Runtime.getRuntime().halt(1);
        });
        Main.main(args);
    }
}
