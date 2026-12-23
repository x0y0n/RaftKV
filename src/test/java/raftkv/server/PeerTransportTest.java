package raftkv.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.PrintStream;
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
        return transport(id, 10, receiver);
    }

    private PeerTransport transport(int id, int maxEntries, PeerTransport.Receiver receiver) throws IOException {
        PeerTransport transport = new PeerTransport(id, "127.0.0.1", nodes, maxEntries, receiver, new Log(id));
        open.add(transport);
        transport.start();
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

    /** A node that starts must be complete before it handles the first message of the others. */
    @Test
    void nothingIsReceivedBeforeTheStart() throws Exception {
        PeerTransport two = new PeerTransport(2, "127.0.0.1", nodes, 10, receivedByTwo::add, new Log(2));
        open.add(two);
        transport(1, message -> {}).send(2, heartbeat(1, 1));
        assertNull(receivedByTwo.poll(300, TimeUnit.MILLISECONDS));
        two.start();
        assertEquals(heartbeat(1, 1), receivedByTwo.poll(30, TimeUnit.SECONDS));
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

    /**
     * Followers rarely talk to each other. If the first message after a restart got lost in the old connection, it would
     * usually be a request for a vote, and the cluster would need a second election.
     */
    @Test
    void theFirstMessageAfterARestartOfTheOtherNodeArrives() throws Exception {
        ByteArrayOutputStream log = new ByteArrayOutputStream();
        PeerTransport one = new PeerTransport(
                1, "127.0.0.1", nodes, 10, message -> {}, new Log(1, new PrintStream(log, true)));
        open.add(one);
        one.start();
        PeerTransport two = transport(2, receivedByTwo::add);
        assertNotNull(sendUntilReceived(one, heartbeat(1, 1)));
        two.close();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!log.toString().contains("event=peer_disconnected")) {
            assertTrue(System.nanoTime() < deadline, "the closed connection was not noticed");
            Thread.onSpinWait();
        }
        transport(2, receivedByTwo::add);
        receivedByTwo.clear();
        one.send(2, heartbeat(2, 1));
        assertEquals(heartbeat(2, 1), receivedByTwo.poll(30, TimeUnit.SECONDS));
    }

    @Test
    void messagesFromUnknownNodesAreRejected() throws Exception {
        transport(2, receivedByTwo::add);
        try (Socket stranger = new Socket("127.0.0.1", nodes.get(2).port())) {
            stranger.setSoTimeout(30_000);
            DataOutputStream out = new DataOutputStream(stranger.getOutputStream());
            out.writeInt(10);
            MessageCodec.write(out, heartbeat(9, 7));
            assertTrue(stranger.getInputStream().read() < 0, "the connection must be closed");
            assertNull(receivedByTwo.poll());
        }
    }

    /** With different limits they would evict different keys and no longer have the same data. */
    @Test
    void nodesWithADifferentEntryLimitIgnoreEachOther() throws Exception {
        PeerTransport one = transport(1, 11, message -> {});
        PeerTransport two = transport(2, 10, receivedByTwo::add);
        for (int i = 0; i < 20; i++) {
            one.send(2, heartbeat(1, 1));
            assertNull(receivedByTwo.poll(10, TimeUnit.MILLISECONDS));
        }
        // The counterpart: with the same limit, the same messages arrive.
        one.close();
        assertNotNull(sendUntilReceived(transport(1, 10, message -> {}), heartbeat(1, 1)));
        two.close();
    }
}
