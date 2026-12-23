package raftkv.protocol;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class AddressTest {

    @Test
    void parsesHostAndPort() {
        assertEquals(new Address("localhost", 7001), Address.parse("localhost:7001"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "localhost", "localhost:", ":7001", "localhost:x", "localhost:0", "localhost:65536", "a:1:2"})
    void rejectsInvalidAddresses(String text) {
        assertThrows(IllegalArgumentException.class, () -> Address.parse(text));
    }

    @Test
    void parsesAClusterSortedById() {
        Map<Integer, Address> cluster = Address.parseCluster("3=c:3,1=a:1,2=b:2");
        assertEquals(List.of(1, 2, 3), List.copyOf(cluster.keySet()));
        assertEquals(new Address("b", 2), cluster.get(2));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "1", "1=a", "x=a:1", "0=a:1", "1=a:1,", "1=a:1,1=b:2", "1=a:1=2"})
    void rejectsInvalidClusters(String text) {
        assertThrows(IllegalArgumentException.class, () -> Address.parseCluster(text));
    }
}
