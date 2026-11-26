package com.example.taskqueue;

import java.util.*;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/** Stores only durable task references; never a second source of task state. */
public final class BoundedPriorityQueue {
    public record Entry(String id, int priority, long createdAt) {
        public static Entry of(Task task) { return new Entry(task.id(), task.priority(), task.createdAt()); }
    }
    private static final Comparator<Entry> ORDER = Comparator.comparingInt(Entry::priority).reversed()
            .thenComparingLong(Entry::createdAt).thenComparing(Entry::id);
    private final int capacity;
    private final NavigableSet<Entry> entries = new TreeSet<>(ORDER);
    private final Set<String> ids = new HashSet<>();
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition notEmpty = lock.newCondition();
    private boolean closed;

    public BoundedPriorityQueue(int capacity) {
        if (capacity < 1) throw new IllegalArgumentException("capacity must be positive");
        this.capacity = capacity;
    }
    public boolean offer(Entry entry) {
        lock.lock();
        try {
            if (closed || ids.contains(entry.id())) return false;
            if (entries.size() == capacity) {
                Entry worst = entries.last();
                if (ORDER.compare(entry, worst) >= 0) return false;
                // Evict only the in-memory reference: the task remains QUEUED in H2.
                entries.remove(worst);
                ids.remove(worst.id());
            }
            entries.add(entry);
            ids.add(entry.id());
            notEmpty.signal();
            return true;
        } finally { lock.unlock(); }
    }
    public Entry take() throws InterruptedException {
        lock.lockInterruptibly();
        try {
            while (entries.isEmpty() && !closed) notEmpty.await();
            if (closed) return null;
            Entry first = entries.pollFirst();
            ids.remove(first.id());
            return first;
        } finally { lock.unlock(); }
    }
    public int closeAndClear() {
        lock.lock();
        try {
            closed = true;
            int size = entries.size();
            entries.clear();
            ids.clear();
            notEmpty.signalAll();
            return size;
        } finally { lock.unlock(); }
    }
    public int size() {
        lock.lock();
        try { return entries.size(); } finally { lock.unlock(); }
    }
    public int capacity() { return capacity; }
}
