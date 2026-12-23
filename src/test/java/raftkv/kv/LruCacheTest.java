package raftkv.kv;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

/** Every value starts with its key, so the list of values also shows the order of the keys. */
class LruCacheTest {

    private static LruCache<String, String> cacheWith(int capacity, String... keys) {
        LruCache<String, String> cache = new LruCache<>(capacity);
        for (String key : keys) {
            cache.put(key, key);
        }
        return cache;
    }

    @Test
    void theNewestEntryIsFirst() {
        assertEquals(List.of("c", "b", "a"), cacheWith(3, "a", "b", "c").valuesByRecency());
    }

    @Test
    void aNewKeyEvictsTheLeastRecentlyUsedOne() {
        LruCache<String, String> cache = cacheWith(3, "a", "b", "c");
        assertEquals("a", cache.put("d", "d"));
        assertNull(cache.get("a"));
        assertEquals(List.of("d", "c", "b"), cache.valuesByRecency());
        assertEquals(3, cache.size());
    }

    @Test
    void getChangesTheEvictionOrder() {
        LruCache<String, String> cache = cacheWith(3, "a", "b", "c");
        assertEquals("a", cache.get("a")); // tail
        assertEquals(List.of("a", "c", "b"), cache.valuesByRecency());
        assertEquals("c", cache.get("c")); // middle
        assertEquals("c", cache.get("c")); // already first
        assertEquals(List.of("c", "a", "b"), cache.valuesByRecency());
        assertEquals("b", cache.put("d", "d"));
        assertEquals("a", cache.put("e", "e"));
        assertEquals("c", cache.put("f", "f"));
    }

    @Test
    void getOfAMissingKeyChangesNothing() {
        LruCache<String, String> cache = cacheWith(2, "a", "b");
        assertNull(cache.get("x"));
        assertEquals(List.of("b", "a"), cache.valuesByRecency());
    }

    @Test
    void updatingAKeyReplacesItsValueAndEvictsNothing() {
        LruCache<String, String> cache = cacheWith(2, "a", "b");
        assertNull(cache.put("a", "a2"));
        assertEquals(List.of("a2", "b"), cache.valuesByRecency());
        assertEquals("b", cache.put("c", "c"));
    }

    @Test
    void capacityOne() {
        LruCache<String, String> cache = cacheWith(1, "a");
        assertNull(cache.put("a", "a2"));
        assertEquals("a2", cache.put("b", "b"));
        assertNull(cache.get("a"));
        assertEquals("b", cache.get("b"));
        assertEquals("b", cache.remove("b"));
        assertEquals(0, cache.size());
        assertNull(cache.put("c", "c"));
        assertEquals(List.of("c"), cache.valuesByRecency());
    }

    @Test
    void removesHeadMiddleAndTail() {
        LruCache<String, String> cache = cacheWith(5, "a", "b", "c", "d", "e");
        assertEquals("e", cache.remove("e"));
        assertEquals(List.of("d", "c", "b", "a"), cache.valuesByRecency());
        assertEquals("a", cache.remove("a"));
        assertEquals(List.of("d", "c", "b"), cache.valuesByRecency());
        assertEquals("c", cache.remove("c"));
        assertEquals(List.of("d", "b"), cache.valuesByRecency());
        assertNull(cache.remove("c"));
        assertEquals(2, cache.size());

        cacheStillEvictsInOrder(cache);
    }

    /** The order of evictions uses the links in the other direction than valuesByRecency. */
    private static void cacheStillEvictsInOrder(LruCache<String, String> cache) {
        for (String key : List.of("1", "2", "3")) {
            assertNull(cache.put(key, key));
        }
        assertEquals("b", cache.put("4", "4"));
        assertEquals("d", cache.put("5", "5"));
        assertEquals("1", cache.put("6", "6"));
    }

    @Test
    void theOnlyEntryCanBeRemoved() {
        LruCache<String, String> cache = cacheWith(3, "a");
        assertEquals("a", cache.remove("a"));
        assertEquals(List.of(), cache.valuesByRecency());
        cache.put("b", "b");
        assertEquals(List.of("b"), cache.valuesByRecency());
    }

    @Test
    void capacityMustBePositive() {
        assertThrows(IllegalArgumentException.class, () -> new LruCache<String, String>(0));
    }

    /** The reference is a plain list, most recent first, that is searched from the start every time. */
    @Test
    void behavesLikeASimpleListInALongRandomRun() {
        Random random = new Random(1);
        for (int capacity = 1; capacity <= 6; capacity++) {
            LruCache<String, String> cache = new LruCache<>(capacity);
            List<String> model = new ArrayList<>();
            for (int i = 0; i < 5_000; i++) {
                String key = String.valueOf((char) ('a' + random.nextInt(9)));
                String old = model.stream().filter(value -> value.startsWith(key)).findFirst().orElse(null);
                switch (random.nextInt(4)) {
                    case 0 -> {
                        model.remove(old);
                        assertEquals(old, cache.remove(key));
                    }
                    case 1 -> {
                        if (model.remove(old)) {
                            model.add(0, old);
                        }
                        assertEquals(old, cache.get(key));
                    }
                    default -> {
                        model.remove(old);
                        String evicted = model.size() == capacity ? model.remove(capacity - 1) : null;
                        model.add(0, key + i);
                        assertEquals(evicted, cache.put(key, key + i));
                    }
                }
                assertEquals(model, cache.valuesByRecency());
                assertEquals(model.size(), cache.size());
            }
        }
    }
}
