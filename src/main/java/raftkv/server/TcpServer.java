package raftkv.server;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;

/** Accepts a limited number of connections and serves each one in its own virtual thread. */
final class TcpServer implements AutoCloseable {

    interface ConnectionHandler {
        void handle(Socket socket) throws IOException, InterruptedException;
    }

    private final ServerSocket serverSocket = new ServerSocket();
    private final Set<Socket> connections = ConcurrentHashMap.newKeySet();
    private final Semaphore freePlaces;
    private final ConnectionHandler serve;
    private final ConnectionHandler refuse;
    private final Log log;
    private final Thread acceptor;

    /**
     * @param serve handles a connection until it ends. The socket is closed afterwards.
     * @param refuse called instead if there are too many connections. Must not block.
     */
    TcpServer(String name, InetSocketAddress address, int maxConnections, ConnectionHandler serve,
            ConnectionHandler refuse, Log log) throws IOException {
        this.freePlaces = new Semaphore(maxConnections);
        this.serve = serve;
        this.refuse = refuse;
        this.log = log;
        try {
            serverSocket.bind(address);
        } catch (IOException e) {
            serverSocket.close();
            throw new IOException("cannot listen on " + address + ": " + e.getMessage(), e);
        }
        // Not a daemon thread: it keeps the process alive.
        acceptor = Thread.ofPlatform().name(name).start(this::acceptLoop);
    }

    int port() {
        return serverSocket.getLocalPort();
    }

    private void acceptLoop() {
        while (!serverSocket.isClosed()) {
            try {
                Socket socket = serverSocket.accept();
                if (freePlaces.tryAcquire()) {
                    connections.add(socket);
                    Thread.startVirtualThread(() -> run(socket));
                } else {
                    try (socket) {
                        refuse.handle(socket);
                    }
                }
            } catch (IOException e) {
                if (!serverSocket.isClosed()) {
                    log.error("accept_failed", e);
                }
            } catch (InterruptedException e) {
                throw new IllegalStateException("nobody interrupts this thread", e);
            }
        }
        // Also covers a connection that was accepted while close() was running.
        closeConnections();
    }

    private void run(Socket socket) {
        try (socket) {
            socket.setTcpNoDelay(true);
            serve.handle(socket);
        } catch (IOException disconnected) {
            // Normal: the other side may leave at any time.
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            connections.remove(socket);
            freePlaces.release();
        }
    }

    /** Returns after the port is free again, so that a new server can use it immediately. */
    @Override
    public void close() throws IOException {
        serverSocket.close();
        closeConnections();
        try {
            // The system keeps the port in use until the thread that waits in accept() has ended.
            acceptor.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void closeConnections() {
        for (Socket socket : connections) {
            try {
                socket.close();
            } catch (IOException e) {
                log.error("close_failed", e);
            }
        }
    }
}
