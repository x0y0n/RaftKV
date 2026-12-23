package raftkv.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.SortedMap;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import raftkv.protocol.Address;
import raftkv.raft.Message;

class PeerTransportTest {

    private final SortedMap<Integer, Address> nodes = TestPorts.cluster(2);
    private final List<PeerTransport> open = new ArrayList<>();
    private final BlockingQueue<Message> receivedByTwo = new LinkedBlockingQueue<>();

    private PeerTransport transport(int id, PeerTransport.Receiver receiver) throws IOException {
        PeerTransport transport = new PeerTransport(id, "127.0.0.1", nodes, receiver, new Log(id));
        open.add(transport);
        return transport;
    }

    @AfterEach
    void closeAll() throws IOException {
        for (PeerTransport transport : open) {
            transport.close();
        }
    }

    private static Message heartbeat(long term, int from) {
        return new Message.AppendEntries(term, from, 0, 0, List.of(), 0);
    }

    /** Messages may be lost by design, so the sender repeats them like Raft does. */
    private Message sendUntilReceived(PeerTransport sender, Message message) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < deadline) {
            sender.send(2, message);
            Message received = receivedByTwo.poll(100, TimeUnit.MILLISECONDS);
            if (received != null) {
                return received;
            }
        }
        return null;
    }

    @Test
    void deliversMessagesInOrder() throws Exception {
        PeerTransport one = transport(1, message -> {});
        transport(2, receivedByTwo::add);
        for (int term = 1; term <= 100; term++) {
            one.send(2, heartbeat(term, 1));
        }
        for (int term = 1; term <= 100; term++) {
            assertEquals(heartbeat(term, 1), receivedByTwo.poll(30, TimeUnit.SECONDS));
        }
    }

    @Test
    void sendingToADeadNodeDoesNotBlockAndItIsReachedAfterItsRestart() throws Exception {
        PeerTransport one = transport(1, message -> {});
        for (int i = 0; i < 100_000; i++) {
            one.send(2, heartbeat(1, 1)); // would block forever if send waited
        }
        for (int life = 1; life <= 2; life++) {
            PeerTransport two = transport(2, receivedByTwo::add);
            assertNotNull(sendUntilReceived(one, heartbeat(life, 1)), "life " + life);
            two.close();
            receivedByTwo.clear();
        }
    }

    @Test
    void messagesFromUnknownNodesAreRejected() throws Exception {
        transport(2, receivedByTwo::add);
        try (Socket stranger = new Socket("127.0.0.1", nodes.get(2).port())) {
            stranger.setSoTimeout(30_000);
            MessageCodec.write(new DataOutputStream(stranger.getOutputStream()), heartbeat(9, 7));
            assertTrue(stranger.getInputStream().read() < 0, "the connection must be closed");
            assertNull(receivedByTwo.poll());
        }
    }
}
