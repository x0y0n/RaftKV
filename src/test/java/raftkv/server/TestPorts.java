package raftkv.server;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.ThreadLocalRandom;
import raftkv.protocol.Address;

/** Finds ports for nodes that must know each other's port before they start. */
public final class TestPorts {

    private TestPorts() {}

    public static SortedMap<Integer, Address> cluster(int nodes) {
        SortedMap<Integer, Address> addresses = new TreeMap<>();
        while (addresses.size() < nodes) {
            // Below the range that systems use for outgoing connections, so nobody takes the port in between.
            int port = ThreadLocalRandom.current().nextInt(20_000, 32_000);
            Address address = new Address("127.0.0.1", port);
            if (!addresses.containsValue(address) && isFree(port)) {
                addresses.put(addresses.size() + 1, address);
            }
        }
        return addresses;
    }

    private static boolean isFree(int port) {
        try (ServerSocket socket = new ServerSocket(port, 1, InetAddress.getLoopbackAddress())) {
            return socket.isBound();
        } catch (IOException inUse) {
            return false;
        }
    }
}
