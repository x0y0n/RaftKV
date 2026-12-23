package raftkv.server;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import org.junit.jupiter.api.Test;

class TcpServerTest {

    private static TcpServer start(String name, int port) throws IOException {
        TcpServer server = new TcpServer(name, new InetSocketAddress("127.0.0.1", port), 10,
                socket -> socket.getInputStream().read(), socket -> { }, new Log(1));
        server.start();
        return server;
    }

    /** While a thread waits for connections, the system keeps the port in use, even after the socket is closed. */
    @Test
    void closeReturnsOnlyAfterTheAcceptorThreadHasEnded() throws Exception {
        for (int i = 0; i < 200; i++) {
            String name = "acceptor-under-test-" + i;
            start(name, 0).close();
            long alive = Thread.getAllStackTraces().keySet().stream()
                    .filter(thread -> thread.getName().equals(name))
                    .count();
            assertEquals(0, alive, "round " + i);
        }
    }

    @Test
    void thePortCanBeUsedAgainImmediatelyAfterClose() throws Exception {
        int port = TestPorts.cluster(1).get(1).port();
        for (int i = 0; i < 500; i++) {
            try (TcpServer server = start("acceptor", port); Socket client = new Socket("127.0.0.1", server.port())) {
                assertEquals(port, client.getPort());
            }
        }
    }
}
