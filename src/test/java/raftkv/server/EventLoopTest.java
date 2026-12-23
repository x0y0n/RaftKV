package raftkv.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class EventLoopTest {

    @Test
    void handlesEventsOfManyThreadsOneAfterTheOther() throws Exception {
        int threads = 8;
        int eventsPerThread = 1_000;
        int[] counter = {0}; // not thread-safe on purpose: only correct if a single thread changes it
        CountDownLatch handled = new CountDownLatch(threads * eventsPerThread);
        try (EventLoop<Integer> loop = new EventLoop<>("test", event -> {
            counter[0] += event;
            handled.countDown();
        }, Throwable::printStackTrace)) {
            for (int t = 0; t < threads; t++) {
                Thread.startVirtualThread(() -> {
                    for (int i = 0; i < eventsPerThread; i++) {
                        submit(loop, 1);
                    }
                });
            }
            handled.await(30, TimeUnit.SECONDS);
            assertEquals(threads * eventsPerThread, counter[0]);
        }
    }

    @Test
    void keepsTheOrderOfOneThread() throws Exception {
        List<Integer> seen = new ArrayList<>();
        CountDownLatch handled = new CountDownLatch(100);
        try (EventLoop<Integer> loop = new EventLoop<>("test", event -> {
            seen.add(event);
            handled.countDown();
        }, Throwable::printStackTrace)) {
            List<Integer> sent = new ArrayList<>();
            for (int i = 0; i < 100; i++) {
                sent.add(i);
                loop.submit(i);
            }
            handled.await(30, TimeUnit.SECONDS);
            assertEquals(sent, seen);
        }
    }

    @Test
    void anUnexpectedExceptionStopsTheLoopAndIsReported() throws Exception {
        RuntimeException failure = new RuntimeException("broken");
        CompletableFuture<Throwable> reported = new CompletableFuture<>();
        List<String> handled = new ArrayList<>();
        try (EventLoop<String> loop = new EventLoop<>("test", event -> {
            handled.add(event);
            throw failure;
        }, reported::complete)) {
            loop.submit("first");
            loop.submit("second");
            assertSame(failure, reported.get(30, TimeUnit.SECONDS));
            assertEquals(List.of("first"), handled);
        }
    }

    @Test
    void closeInterruptsTheHandlerAndIsNotAFailure() throws Exception {
        CompletableFuture<Throwable> reported = new CompletableFuture<>();
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch never = new CountDownLatch(1);
        EventLoop<String> loop = new EventLoop<>("test", event -> {
            started.countDown();
            never.await();
        }, reported::complete);
        loop.submit("block");
        started.await();
        loop.close(); // returns only after the thread has ended
        assertFalse(reported.isDone());
    }

    private static void submit(EventLoop<Integer> loop, int event) {
        try {
            loop.submit(event);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }
}
