package raftkv.kv;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * A map with a maximum size that evicts the least recently used entry. The hash map finds a node, and the doubly
 * linked list keeps the nodes in order of use. A node knows both neighbours, so moving or removing it takes O(1).
 *
 * <pre>head (newest) &lt;-&gt; ... &lt;-&gt; (oldest) tail</pre>
 */
final class LruCache<K, V> {

    private static final class Node<K, V> {
        final K key;
        V value;
        Node<K, V> previous;
        Node<K, V> next;

        Node(K key, V value) {
            this.key = key;
            this.value = value;
        }
    }

    private final int capacity;
    private final Map<K, Node<K, V>> nodes = new HashMap<>();
    /** Two fixed nodes without content. Every real node is between them, so it always has two neighbours. */
    private final Node<K, V> head = new Node<>(null, null);
    private final Node<K, V> tail = new Node<>(null, null);

    LruCache(int capacity) {
        if (capacity < 1) {
            throw new IllegalArgumentException("capacity must be at least 1");
        }
        this.capacity = capacity;
        head.next = tail;
        tail.previous = head;
    }

    /** Returns null if the key is missing. Otherwise the key becomes the most recently used one. */
    V get(K key) {
        Node<K, V> node = nodes.get(key);
        if (node == null) {
            return null;
        }
        unlink(node);
        linkFirst(node);
        return node.value;
    }

    /** The key becomes the most recently used one. Returns the value that was evicted to make room, or null. */
    V put(K key, V value) {
        Node<K, V> node = nodes.get(key);
        if (node != null) {
            node.value = value;
            unlink(node);
            linkFirst(node);
            return null;
        }
        V evicted = nodes.size() == capacity ? remove(tail.previous.key) : null;
        node = new Node<>(key, value);
        nodes.put(key, node);
        linkFirst(node);
        return evicted;
    }

    /** Returns the removed value, or null if the key is missing. */
    V remove(K key) {
        Node<K, V> node = nodes.remove(key);
        if (node == null) {
            return null;
        }
        unlink(node);
        return node.value;
    }

    int size() {
        return nodes.size();
    }

    /** The most recently used value first. O(n), used to compare nodes. */
    List<V> valuesByRecency() {
        List<V> values = new ArrayList<>(size());
        for (Node<K, V> node = head.next; node != tail; node = node.next) {
            values.add(node.value);
        }
        return values;
    }

    private void unlink(Node<K, V> node) {
        node.previous.next = node.next;
        node.next.previous = node.previous;
    }

    private void linkFirst(Node<K, V> node) {
        node.previous = head;
        node.next = head.next;
        head.next.previous = node;
        head.next = node;
    }
}
