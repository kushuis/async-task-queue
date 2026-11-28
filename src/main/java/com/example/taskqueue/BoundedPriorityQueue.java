package com.example.taskqueue;

import java.util.*;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * 自实现的有界优先级队列，只存数据库任务的调度引用，不负责保存任务的真实状态。
 * TreeSet 负责排序，锁保证容量判断与出入队原子性，Condition 在队列为空时阻塞消费者。
 */
public final class BoundedPriorityQueue {
    public record Entry(String id, int priority, long createdAt) {
        public static Entry of(Task task) { return new Entry(task.id(), task.priority(), task.createdAt()); }
    }
    // 优先级越大越靠前；同优先级按创建时间排序，同毫秒再用 ID 稳定排序。
    private static final Comparator<Entry> ORDER = Comparator.comparingInt(Entry::priority).reversed()
            .thenComparingLong(Entry::createdAt).thenComparing(Entry::id);
    private final int capacity;
    private final NavigableSet<Entry> entries = new TreeSet<>(ORDER);
    // 单独按 ID 去重，避免同一任务因排序字段不同而出现多个队列引用。
    private final Set<String> ids = new HashSet<>();
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition notEmpty = lock.newCondition();
    private boolean closed;

    public BoundedPriorityQueue(int capacity) {
        if (capacity < 1) throw new IllegalArgumentException("capacity must be positive");
        this.capacity = capacity;
    }
    /** 满队列时允许更优先的任务替换末尾引用；返回 false 也不代表数据库任务丢失。 */
    public boolean offer(Entry entry) {
        lock.lock();
        try {
            if (closed || ids.contains(entry.id())) return false;
            if (entries.size() == capacity) {
                Entry worst = entries.last();
                if (ORDER.compare(entry, worst) >= 0) return false;
                // 仅替换内存引用；被替换任务仍在 H2 排队，后续扫描会再次尝试调度。
                entries.remove(worst);
                ids.remove(worst.id());
            }
            entries.add(entry);
            ids.add(entry.id());
            // 只需唤醒一个等待取任务的消费者，避免无谓唤醒所有线程。
            notEmpty.signal();
            return true;
        } finally { lock.unlock(); }
    }
    public Entry take() throws InterruptedException {
        // 等锁时也能响应中断，便于停机时唤醒并退出。
        lock.lockInterruptibly();
        try {
            // Condition 可能发生虚假唤醒，所以用 while 重新检查，而不是 if。
            while (entries.isEmpty() && !closed) notEmpty.await();
            if (closed) return null;
            Entry first = entries.pollFirst();
            ids.remove(first.id());
            return first;
        } finally { lock.unlock(); }
    }
    /** 停机时关闭队列并唤醒全部等待者；业务任务已落库，因此清空引用是安全的。 */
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
