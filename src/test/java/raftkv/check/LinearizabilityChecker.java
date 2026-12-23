package raftkv.check;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;
import raftkv.protocol.Reply;
import raftkv.protocol.Request;

/**
 * Checks what the clients saw, without looking at the servers. A history is linearizable if every operation can be
 * placed at one moment between its start and its end so that all replies are right.
 *
 * <p>It goes through the starts and ends in the order of time and keeps every state that is still possible. When an
 * operation ends, only the states remain in which it was executed with the reply that the client got. If no state
 * remains, the history is wrong. Keys do not influence each other as long as nothing expires or is evicted, so each key
 * is checked alone.
 */
public final class LinearizabilityChecker {

    /**
     * One key at one moment. {@code executed} are open operations that already took effect, as positions in the list of
     * operations: two clients may send exactly the same command at the same time.
     */
    private record State(String value, Set<Integer> executed) {}

    private record Event(long time, boolean isEnd, int operation) {}

    private LinearizabilityChecker() {}

    /** Returns a description of the first problem, or null if the history is linearizable. */
    public static String findProblem(List<Operation> history) {
        Map<String, List<Operation>> byKey = history.stream()
                .filter(operation -> !operation.isRefused())
                .collect(Collectors.groupingBy(LinearizabilityChecker::key, TreeMap::new, Collectors.toList()));
        for (Map.Entry<String, List<Operation>> key : byKey.entrySet()) {
            String problem = checkKey(key.getValue());
            if (problem != null) {
                return "key " + key.getKey() + ": " + problem;
            }
        }
        return null;
    }

    private static String checkKey(List<Operation> operations) {
        List<Event> events = new ArrayList<>();
        for (int i = 0; i < operations.size(); i++) {
            if (operations.get(i).isUnknown() && isRead(operations.get(i))) {
                continue; // says nothing
            }
            events.add(new Event(operations.get(i).start(), false, i));
            if (!operations.get(i).isUnknown()) {
                events.add(new Event(operations.get(i).end(), true, i));
            }
        }
        // With equal times nobody knows the order, so the operations count as concurrent: starts first.
        events.sort(Comparator.comparingLong(Event::time).thenComparing(Event::isEnd));

        Set<State> possible = Set.of(new State(null, Set.of()));
        Set<Integer> open = new HashSet<>();
        for (Event event : events) {
            int operation = event.operation();
            if (!event.isEnd()) {
                open.add(operation);
                continue;
            }
            Set<State> remaining = new HashSet<>();
            for (State state : reachable(possible, open, operations)) {
                if (state.executed().contains(operation)) {
                    remaining.add(new State(state.value(), without(state.executed(), operation)));
                }
            }
            if (remaining.isEmpty()) {
                return "no order explains the reply to " + operations.get(operation)
                        + ", possible values before it ended: "
                        + possible.stream().map(State::value).distinct().toList() + ", other open operations: "
                        + without(open, operation).stream().map(operations::get).toList();
            }
            open.remove(operation);
            possible = remaining;
        }
        return null;
    }

    /**
     * All states after executing any of the open operations in any order. Leaves out a state if a simpler one was found:
     * the same value with fewer unknown operations executed. The simpler one can still do everything the other can,
     * because an unknown operation may also never happen. Without this, every unknown operation doubles the work.
     */
    private static Set<State> reachable(Set<State> start, Set<Integer> open, List<Operation> operations) {
        Set<State> found = new LinkedHashSet<>();
        start.forEach(state -> found.add(withFittingReads(state, open, operations)));
        Deque<State> unexplored = new ArrayDeque<>(found);
        while (!unexplored.isEmpty()) {
            State state = unexplored.remove();
            for (int i : open) {
                Operation operation = operations.get(i);
                if (!state.executed().contains(i) && replyFits(operation, state.value())) {
                    State next = withFittingReads(
                            new State(valueAfter(operation, state.value()), with(state.executed(), i)),
                            open, operations);
                    if (!simplerOneExists(next, found, operations) && found.add(next)) {
                        unexplored.add(next);
                    }
                }
            }
        }
        return found;
    }

    /** A read changes nothing. So if its reply fits now, it is never wrong to execute it now. */
    private static State withFittingReads(State state, Set<Integer> open, List<Operation> operations) {
        Set<Integer> executed = new HashSet<>(state.executed());
        for (int i : open) {
            if (isRead(operations.get(i)) && replyFits(operations.get(i), state.value())) {
                executed.add(i);
            }
        }
        return new State(state.value(), executed);
    }

    private static boolean isRead(Operation operation) {
        return operation.request() instanceof Request.Get;
    }

    private static boolean simplerOneExists(State state, Set<State> found, List<Operation> operations) {
        Set<Integer> known = new HashSet<>(state.executed());
        known.removeIf(i -> operations.get(i).isUnknown());
        return known.size() < state.executed().size() && found.stream().anyMatch(simpler ->
                Objects.equals(simpler.value(), state.value())
                        && simpler.executed().containsAll(known) && state.executed().containsAll(simpler.executed()));
    }

    /** @param value the value of the key before the operation, or null */
    static boolean replyFits(Operation operation, String value) {
        if (operation.isUnknown()) {
            return true;
        }
        Reply expected = switch (operation.request()) {
            case Request.Put put -> new Reply.Ok();
            case Request.Get get -> value == null ? new Reply.NotFound() : new Reply.Value(value);
            case Request.Delete delete -> value == null ? new Reply.NotFound() : new Reply.Deleted();
            case Request.Status status -> throw new IllegalArgumentException("STATUS has no key");
        };
        return operation.reply().equals(expected.format());
    }

    static String valueAfter(Operation operation, String value) {
        return switch (operation.request()) {
            case Request.Put put -> put.value();
            case Request.Delete delete -> null;
            default -> value;
        };
    }

    private static String key(Operation operation) {
        return switch (operation.request()) {
            case Request.Put put when put.ttlSeconds() != Request.NO_TTL ->
                    throw new IllegalArgumentException("the checker does not know TTLs: " + operation);
            case Request.Put put -> put.key();
            case Request.Get get -> get.key();
            case Request.Delete delete -> delete.key();
            case Request.Status status -> throw new IllegalArgumentException("STATUS has no key");
        };
    }

    private static Set<Integer> with(Set<Integer> set, int operation) {
        Set<Integer> copy = new HashSet<>(set);
        copy.add(operation);
        return copy;
    }

    private static Set<Integer> without(Set<Integer> set, int operation) {
        Set<Integer> copy = new HashSet<>(set);
        copy.remove(operation);
        return copy;
    }
}
