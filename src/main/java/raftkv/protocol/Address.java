package raftkv.protocol;

import java.util.SortedMap;
import java.util.TreeMap;

/** Host and port of a server. The host name is looked up at every connection, because it may move. */
public record Address(String host, int port) {

    /** Parses {@code host:port}. */
    public static Address parse(String text) {
        String[] parts = text.split(":", -1);
        if (parts.length != 2 || parts[0].isEmpty() || !parts[1].matches("[0-9]{1,5}")
                || Integer.parseInt(parts[1]) < 1 || Integer.parseInt(parts[1]) > 65_535) {
            throw new IllegalArgumentException("expected host:port with a port from 1 to 65535, got '" + text + "'");
        }
        return new Address(parts[0], Integer.parseInt(parts[1]));
    }

    /** Parses {@code 1=host:port,2=host:port,...}. */
    public static SortedMap<Integer, Address> parseCluster(String text) {
        SortedMap<Integer, Address> nodes = new TreeMap<>();
        for (String node : text.split(",", -1)) {
            String[] parts = node.split("=", -1);
            if (parts.length != 2 || !parts[0].matches("[1-9][0-9]{0,8}")) {
                throw new IllegalArgumentException("expected id=host:port, got '" + node + "'");
            }
            if (nodes.put(Integer.parseInt(parts[0]), parse(parts[1])) != null) {
                throw new IllegalArgumentException("node " + parts[0] + " is given twice");
            }
        }
        return nodes;
    }
}
