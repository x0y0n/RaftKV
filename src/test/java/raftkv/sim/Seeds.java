package raftkv.sim;

import static org.junit.jupiter.api.Assertions.fail;

import java.util.List;
import java.util.stream.LongStream;

/** Which seeds a test uses and how a failure is reported. */
final class Seeds {

    private Seeds() {}

    /** Seeds 1 to 100, or {@code -Pseeds=1000} for more, or {@code -Pseed=17} for exactly one. */
    static LongStream all() {
        Long one = Long.getLong("raftkv.seed");
        return one != null ? LongStream.of(one) : LongStream.rangeClosed(1, Long.getLong("raftkv.seeds", 100));
    }

    /** Fails with everything that is needed to repeat the run. */
    static void check(boolean condition, String problem, long seed, Simulation simulation) {
        if (!condition) {
            List<String> trace = simulation.trace;
            fail(problem + "\nseed " + seed + ", repeat with: ./gradlew test -Pseed=" + seed + " --tests '"
                    + StackWalker.getInstance(StackWalker.Option.RETAIN_CLASS_REFERENCE).getCallerClass().getSimpleName()
                    + "'\nviolations: " + simulation.violations + "\nlast events:\n"
                    + String.join("\n", trace.subList(Math.max(0, trace.size() - 40), trace.size())));
        }
    }
}
