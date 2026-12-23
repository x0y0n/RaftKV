package raftkv.check;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

/** Hand-written histories with a known answer. The two numbers are the start and the end of each operation. */
class LinearizabilityCheckerTest {

    private static final String UNKNOWN = "ERR UNKNOWN_OUTCOME maybe";

    private static Operation op(String command, long start, long end, String reply) {
        return new Operation(command, start, end, reply);
    }

    private static String value(String text) {
        return "VALUE \"" + text + "\"";
    }

    private static void accepts(Operation... history) {
        assertNull(LinearizabilityChecker.findProblem(List.of(history)));
    }

    private static void rejects(Operation... history) {
        assertNotNull(LinearizabilityChecker.findProblem(List.of(history)));
    }

    // --- wrong histories

    @Test
    void rejectsAStaleRead() {
        rejects(op("PUT x 1", 0, 1, "OK"), op("PUT x 2", 2, 3, "OK"), op("GET x", 4, 5, value("1")));
    }

    @Test
    void rejectsALostWrite() {
        rejects(op("PUT x 1", 0, 1, "OK"), op("GET x", 2, 3, "NOT_FOUND"));
        rejects(op("PUT x 1", 0, 1, "OK"), op("DELETE x", 2, 3, "NOT_FOUND"));
    }

    @Test
    void rejectsAWriteThatWasExecutedTwice() {
        rejects(op("PUT x 1", 0, 9, "OK"), op("GET x", 1, 2, value("1")), op("PUT x 2", 3, 4, "OK"),
                op("GET x", 10, 11, value("1")));
        rejects(op("PUT x 1", 0, 9, UNKNOWN), op("GET x", 1, 2, value("1")), op("PUT x 2", 3, 4, "OK"),
                op("GET x", 10, 11, value("1")));
    }

    /** Each read alone would be fine during the write, but time must not run backwards between them. */
    @Test
    void rejectsNewThenOldDuringOneWrite() {
        rejects(op("PUT x 1", 0, 1, "OK"), op("PUT x 2", 2, 20, "OK"),
                op("GET x", 3, 4, value("2")), op("GET x", 5, 6, value("1")));
    }

    @Test
    void rejectsAValueThatNobodyWroteOrThatWasRefused() {
        rejects(op("GET x", 0, 1, value("7")));
        rejects(op("PUT x 1", 0, 1, "ERR NO_LEADER not executed"), op("GET x", 2, 3, value("1")));
        rejects(op("GET x", 0, 1, value("1")), op("PUT x 1", 2, 3, "OK"));
    }

    // --- correct histories

    @Test
    void acceptsOldAndNewValueDuringAWrite() {
        accepts(op("PUT x 1", 0, 1, "OK"), op("PUT x 2", 2, 20, "OK"),
                op("GET x", 3, 4, value("1")), op("GET x", 5, 6, value("2")), op("GET x", 7, 8, value("2")));
    }

    @Test
    void acceptsConcurrentWritesInAnyOrder() {
        Operation one = op("PUT x 1", 0, 10, "OK");
        Operation two = op("PUT x 2", 5, 15, "OK");
        accepts(one, two, op("GET x", 20, 21, value("1")));
        accepts(one, two, op("GET x", 20, 21, value("2")));
        accepts(one, op("DELETE x", 5, 15, "DELETED"), op("GET x", 20, 21, "NOT_FOUND"));
        accepts(one, op("DELETE x", 5, 15, "NOT_FOUND"), op("GET x", 20, 21, value("1")));
    }

    @Test
    void acceptsAnUnknownWriteThatHappensNeverOrMuchLater() {
        Operation known = op("PUT x 1", 0, 1, "OK");
        Operation unknown = op("PUT x 2", 2, 3, UNKNOWN);
        accepts(known, unknown, op("GET x", 100, 101, value("1")));
        accepts(known, unknown, op("GET x", 100, 101, value("1")), op("GET x", 200, 201, value("2")));
        accepts(known, op("DELETE x", 2, 3, null), op("GET x", 4, 5, value("1")), op("GET x", 6, 7, "NOT_FOUND"));
    }

    @Test
    void keysAreIndependentAndEqualTimesCountAsConcurrent() {
        accepts(op("PUT x 1", 0, 1, "OK"), op("GET y", 2, 3, "NOT_FOUND"));
        accepts(op("PUT x 1", 0, 5, "OK"), op("GET x", 5, 6, "NOT_FOUND"));
    }

    @Test
    void theSameCommandOfTwoClientsAtTheSameTimeCountsTwice() {
        Operation put = op("PUT x 1", 0, 1, "OK");
        accepts(put, op("DELETE x", 2, 3, "DELETED"), op("DELETE x", 2, 3, "NOT_FOUND"));
        rejects(put, op("DELETE x", 2, 3, "DELETED"), op("DELETE x", 2, 3, "DELETED"));
    }

    // --- comparison with the definition

    /** Small random histories, compared with a check that simply tries every order. */
    @Test
    void agreesWithTryingEveryOrder() {
        Random random = new Random(1);
        int linearizable = 0;
        int rounds = 20_000;
        for (int round = 0; round < rounds; round++) {
            List<Operation> history = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                history.add(randomOperation(random));
            }
            boolean expected = someOrderFits(history, null);
            assertEquals(expected, LinearizabilityChecker.findProblem(history) == null, history.toString());
            linearizable += expected ? 1 : 0;
        }
        assertTrue(linearizable > rounds / 20 && linearizable < rounds * 19 / 20, "one-sided: " + linearizable);
    }

    private static Operation randomOperation(Random random) {
        long start = random.nextInt(12);
        long end = start + random.nextInt(8);
        boolean unknown = random.nextInt(5) == 0;
        return switch (random.nextInt(4)) {
            case 0, 1 -> op("PUT x " + random.nextInt(2), start, end, unknown ? UNKNOWN : "OK");
            case 2 -> op("DELETE x", start, end, unknown ? UNKNOWN : random.nextBoolean() ? "DELETED" : "NOT_FOUND");
            default -> op("GET x", start, end,
                    unknown ? UNKNOWN : random.nextInt(3) == 0 ? "NOT_FOUND" : value("" + random.nextInt(2)));
        };
    }

    /** Tries every operation as the next one. Unknown operations may also be left out. */
    private static boolean someOrderFits(List<Operation> remaining, String value) {
        if (remaining.stream().allMatch(Operation::isUnknown)) {
            return true;
        }
        for (Operation next : remaining) {
            boolean anotherOneCameBefore = remaining.stream()
                    .anyMatch(other -> !other.isUnknown() && other.end() < next.start());
            if (!anotherOneCameBefore && LinearizabilityChecker.replyFits(next, value)) {
                List<Operation> rest = new ArrayList<>(remaining);
                rest.remove(next);
                if (someOrderFits(rest, LinearizabilityChecker.valueAfter(next, value))) {
                    return true;
                }
            }
        }
        return false;
    }
}
