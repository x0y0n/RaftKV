package raftkv.server;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.function.Consumer;

/**
 * One thread that handles events one after the other. State that is only touched by the handler
 * needs no locks, because no second thread can see it.
 */
public final class EventLoop<E> implements AutoCloseable {

    private static final int QUEUE_CAPACITY = 4_096;

    private final BlockingQueue<E> queue = new ArrayBlockingQueue<>(QUEUE_CAPACITY);
    private final Consumer<E> handler;
    private final Consumer<Throwable> onFatal;
    private final Thread thread;

    /**
     * @param onFatal called once if the handler throws. The loop has ended then, because the state may be
     *     half changed and must not be used any more.
     */
    public EventLoop(Consumer<E> handler, Consumer<Throwable> onFatal) {
        this.handler = handler;
        this.onFatal = onFatal;
        this.thread = Thread.ofPlatform().name("event-loop").daemon().start(this::run);
    }

    /** Adds an event. Blocks while the queue is full, which slows down the senders instead of using more memory. */
    public void submit(E event) throws InterruptedException {
        queue.put(event);
    }

    private void run() {
        try {
            while (true) {
                handler.accept(queue.take());
            }
        } catch (InterruptedException closed) {
            // close() was called
        } catch (Throwable failure) {
            onFatal.accept(failure);
        }
    }

    @Override
    public void close() {
        thread.interrupt();
    }
}
