package org.example.loadtest.store;

import org.example.loadtest.model.KafkaTestConfig;
import org.example.loadtest.model.RequestResult;
import org.example.loadtest.model.TestStatus;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Component;

import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.ConcurrentLinkedQueue;

@Component
public class InMemoryTestStore {
    private static final int MAX_SAMPLES = 50000;

    private final AtomicLong totalSent = new AtomicLong(0);
    private final AtomicLong totalSuccess = new AtomicLong(0);
    private final AtomicLong totalFailed = new AtomicLong(0);
    private final AtomicReference<TestStatus> status = new AtomicReference<>(TestStatus.IDLE);
    private final AtomicReference<KafkaTestConfig> config = new AtomicReference<>();

    private final ConcurrentLinkedQueue<RequestResult> samples = new ConcurrentLinkedQueue<>();
    private final Deque<Long> tpsWindow = new ArrayDeque<>(); // 1-second TPS sliding window
    private long lastSecond = System.currentTimeMillis() / 1000;

    public void recordResult(RequestResult result) {
        totalSent.incrementAndGet();
        if (result.isSuccess()) {
            totalSuccess.incrementAndGet();
        } else {
            totalFailed.incrementAndGet();
        }

        if (samples.size() < MAX_SAMPLES) {
            samples.offer(result);
        }

        updateTpsWindow();
    }

    private synchronized void updateTpsWindow() {
        long currentSecond = System.currentTimeMillis() / 1000;
        if (currentSecond > lastSecond) {
            tpsWindow.addLast(totalSent.get());
            if (tpsWindow.size() > 1) {
                tpsWindow.removeFirst();
            }
            lastSecond = currentSecond;
        }
    }

    public double calculateCurrentTps() {
        if (tpsWindow.size() < 2) {
            return 0;
        }
        long messages = tpsWindow.getLast() - tpsWindow.getFirst();
        long seconds = tpsWindow.size() - 1;
        return seconds > 0 ? (double) messages / seconds : 0;
    }

    public long getTotalSent() {
        return totalSent.get();
    }

    public long getTotalSuccess() {
        return totalSuccess.get();
    }

    public long getTotalFailed() {
        return totalFailed.get();
    }

    public TestStatus getStatus() {
        return status.get();
    }

    public void setStatus(TestStatus newStatus) {
        status.set(newStatus);
    }

    public KafkaTestConfig getConfig() {
        return config.get();
    }

    public void setConfig(KafkaTestConfig cfg) {
        config.set(cfg);
    }

    public List<RequestResult> getSamples() {
        return new ArrayList<>(samples);
    }

    public void reset() {
        totalSent.set(0);
        totalSuccess.set(0);
        totalFailed.set(0);
        samples.clear();
        tpsWindow.clear();
        status.set(TestStatus.IDLE);
        config.set(null);
        lastSecond = System.currentTimeMillis() / 1000;
    }
}
