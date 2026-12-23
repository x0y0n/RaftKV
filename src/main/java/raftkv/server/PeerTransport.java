package raftkv.server;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.HashMap;
import java.util.Map;
import java.util.SortedMap;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import raftkv.protocol.Address;
import raftkv.raft.Message;

/**
 * Sends messages to the other nodes and receives theirs. Each node opens one connection to every other node and
 * only sends on it. Messages may get lost: Raft repeats what is important.
 *
 * <p>A connection starts with the entry limit of the sender. With different limits, nodes would evict different keys.
 */
public final class PeerTransport implements AutoCloseable {

    public interface Receiver {
        void receive(Message message) throws InterruptedException;
    }

    private static final int MAX_CONNECTIONS = 100;
    private static final int QUEUE_CAPACITY = 1_000;
    private static final int CONNECT_TIMEOUT_MILLIS = 500;

    private final Map<Integer, Peer> peers = new HashMap<>();
    private final int maxEntries;
    private final Receiver receiver;
    private final Log log;
    private final TcpServer server;

    /**
     * Takes the port. Nothing is sent or received before {@link #start}.
     *
     * @param nodes the addresses of all nodes including this one
     */
    public PeerTransport(int id, String host, SortedMap<Integer, Address> nodes, int maxEntries, Receiver receiver,
            Log log) throws IOException {
        this.maxEntries = maxEntries;
        this.receiver = receiver;
        this.log = log;
        nodes.forEach((peerId, address) -> {
            if (peerId != id) {
                peers.put(peerId, new Peer(peerId, address));
            }
        });
        this.server = new TcpServer("peer-acceptor", new InetSocketAddress(host, nodes.get(id).port()),
                MAX_CONNECTIONS, this::serve, socket -> { }, log);
    }

    /** The receiver may be called, and may call {@link #send}, before this method returns. */
    public void start() {
        peers.values().forEach(peer -> peer.thread.start());
        server.start();
    }

    /** Never blocks. The message is dropped if the queue is full. */
    public void send(int to, Message message) {
        peers.get(to).queue.offer(message);
    }

    private void serve(Socket socket) throws IOException, InterruptedException {
        DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
        int otherLimit = in.readInt();
        if (otherLimit != maxEntries) {
            log.info("max_entries_differs", "own", maxEntries, "other", otherLimit,
                    "address", socket.getRemoteSocketAddress());
            in.transferTo(OutputStream.nullOutputStream()); // closing would only cause endless reconnects
            return;
        }
        for (Message message = MessageCodec.read(in); message != null; message = MessageCodec.read(in)) {
            if (!peers.containsKey(message.from())) {
                log.info("unknown_peer_rejected", "id", message.from(), "address", socket.getRemoteSocketAddress());
                return;
            }
            receiver.receive(message);
        }
    }

    /** The outgoing connection to one node. */
    private final class Peer {
        private final int id;
        private final Address address;
        private final BlockingQueue<Message> queue = new ArrayBlockingQueue<>(QUEUE_CAPACITY);
        private final Thread thread;
        private Socket socket; // null while there is no connection
        private DataOutputStream out;
        private boolean unreachable;

        Peer(int id, Address address) {
            this.id = id;
            this.address = address;
            this.thread = Thread.ofVirtual().name("peer-" + id).unstarted(this::run);
        }

        private void run() {
            try {
                while (true) {
                    Message message = queue.take();
                    try {
                        if (socket == null || socket.isClosed()) {
                            connect();
                        }
                        MessageCodec.write(out, message);
                        if (queue.isEmpty()) {
                            out.flush();
                        }
                    } catch (IOException e) {
                        connectionLost(e);
                    }
                }
            } catch (InterruptedException closed) {
                disconnect();
            }
        }

        private void connect() throws IOException {
            Socket newSocket = new Socket();
            try {
                newSocket.connect(new InetSocketAddress(address.host(), address.port()), CONNECT_TIMEOUT_MILLIS);
                newSocket.setTcpNoDelay(true);
                out = new DataOutputStream(new BufferedOutputStream(newSocket.getOutputStream()));
                out.writeInt(maxEntries);
            } catch (IOException e) {
                newSocket.close();
                throw e;
            }
            socket = newSocket;
            unreachable = false;
            log.info("peer_connected", "peer", id);
            Thread.ofVirtual().start(() -> closeWithOtherSide(newSocket));
        }

        /**
         * The other side never sends anything here, so reading ends only with the connection. Without this, a write to
         * a node that was restarted would seem to work, and the message would be lost.
         */
        private void closeWithOtherSide(Socket connection) {
            try (connection) {
                connection.getInputStream().read();
            } catch (IOException connectionLost) {
                // the same
            }
            log.info("peer_disconnected", "peer", id);
        }

        /** The next message tries to connect again. Heartbeats and elections set the pace, so no extra delay is needed. */
        private void connectionLost(IOException e) {
            disconnect();
            queue.clear(); // these messages are outdated
            if (!unreachable) {
                unreachable = true;
                log.info("peer_unreachable", "peer", id, "reason", e.getMessage());
            }
        }

        private void disconnect() {
            if (socket != null) {
                try {
                    socket.close();
                } catch (IOException e) {
                    log.error("close_failed", e);
                }
                socket = null;
            }
        }
    }

    @Override
    public void close() throws IOException {
        server.close();
        for (Peer peer : peers.values()) {
            peer.thread.interrupt();
        }
    }
}
