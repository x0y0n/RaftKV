package raftkv.sim;

/** Prints the trace of one run. {@link DeterminismTest} starts it in a separate process. */
final class TraceMain {

    private TraceMain() {}

    public static void main(String[] args) {
        System.out.print(DeterminismTest.trace(Long.parseLong(args[0])));
    }
}
