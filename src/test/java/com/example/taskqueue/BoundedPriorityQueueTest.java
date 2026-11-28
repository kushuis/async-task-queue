package com.example.taskqueue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class BoundedPriorityQueueTest {
    private BoundedPriorityQueue.Entry entry(String id, int priority, long time) {
        return new BoundedPriorityQueue.Entry(id, priority, time);
    }
    @Test void boundsDeduplicationPriorityAndFifo() throws Exception {
        var queue = new BoundedPriorityQueue(3);
        assertTrue(queue.offer(entry("low", 0, 1)));
        assertTrue(queue.offer(entry("same-old", 5, 2)));
        assertTrue(queue.offer(entry("same-new", 5, 3)));
        assertFalse(queue.offer(entry("same-old", 9, 4)));
        assertFalse(queue.offer(entry("lower", 0, 10)));
        assertTrue(queue.offer(entry("urgent", 9, 10)));
        assertEquals(3, queue.size());
        assertEquals("urgent", queue.take().id());
        assertEquals("same-old", queue.take().id());
        assertEquals("same-new", queue.take().id());
    }
    @Test void closeUnblocksWaitingConsumer() throws Exception {
        var queue = new BoundedPriorityQueue(1);
        var executor = Executors.newSingleThreadExecutor();
        try {
            Future<BoundedPriorityQueue.Entry> waiting = executor.submit(queue::take);
            queue.closeAndClear();
            assertNull(waiting.get(1, TimeUnit.SECONDS));
            assertFalse(queue.offer(entry("closed", 1, 1)));
        } finally { executor.shutdownNow(); }
    }
    @Test void multipleProducersAndConsumersNeverExceedCapacity() throws Exception {
        var queue = new BoundedPriorityQueue(16);
        var executor = Executors.newFixedThreadPool(8);
        var failedBound = new AtomicBoolean();
        List<Future<?>> futures = new ArrayList<>();
        try {
            for (int p = 0; p < 4; p++) {
                int producer = p;
                futures.add(executor.submit(() -> {
                    for (int i = 0; i < 2000; i++) {
                        queue.offer(entry(producer + "-" + i, i % 10, i));
                        if (queue.size() > queue.capacity()) failedBound.set(true);
                    }
                }));
            }
            for (int c = 0; c < 4; c++) executor.submit(() -> {
                try { while (queue.take() != null) { /* 持续取出队列引用，模拟多个消费者 */ } }
                catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
            });
            for (Future<?> future : futures) future.get(5, TimeUnit.SECONDS);
            queue.closeAndClear();
            assertFalse(failedBound.get());
        } finally {
            queue.closeAndClear();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(2, TimeUnit.SECONDS));
        }
    }
    @Test void invalidCapacityRejected() { assertThrows(IllegalArgumentException.class, () -> new BoundedPriorityQueue(0)); }
}
