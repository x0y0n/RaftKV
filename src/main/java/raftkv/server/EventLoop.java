package raftkv.server;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.function.Consumer;

/**
 * One thread that handles events one after the other. State that is only touched by the handler
 * needs no locks, because no second thread can see it.
 */
public final class EventLoop<E> implements AutoCloseable {

    public interface Handler<E> {
        void handle(E event) throws Exception;
    }

    private static final int QUEUE_CAPACITY = 4_096;

    private final BlockingQueue<E> queue = new ArrayBlockingQueue<>(QUEUE_CAPACITY);
    private final Handler<E> handler;
    private final Consumer<Throwable> onFatal;
    private final Thread thread;
    private volatile boolean closed;

    /**
     * @param onFatal called once if the handler throws. The loop has ended then, because the state may be
     *     half changed and must not be used any more.
     */
    public EventLoop(String threadName, Handler<E> handler, Consumer<Throwable> onFatal) {
        this.handler = handler;
        this.onFatal = onFatal;
        this.thread = Thread.ofPlatform().name(threadName).daemon().start(this::run);
    }

    /** Adds an event. Blocks while the queue is full, which slows down the senders instead of using more memory. */
    public void submit(E event) throws InterruptedException {
        queue.put(event);
    }

    private void run() {
        try {
            while (true) {
                handler.handle(queue.take());
            }
        } catch (Throwable failure) {
            if (!closed) { // otherwise it is only the interrupt from close()
                onFatal.accept(failure);
            }
        }
    }

    /** Stops the thread, like a crash: queued events are dropped. Returns after the thread has ended. */
    @Override
    public void close() {
        closed = true;
        thread.interrupt();
        try {
            thread.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
