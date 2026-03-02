package org.example.loadtest.agent;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.loadtest.model.MetricsSnapshot;
import org.example.loadtest.model.RequestResult;
import org.example.loadtest.store.InMemoryTestStore;
import org.springframework.stereotype.Component;
import java.util.*;
import java.util.stream.Collectors;

@Slf4j
@Component
@RequiredArgsConstructor
public class MetricsCollectorAgent {
    private final InMemoryTestStore store;
    private long startTime;

    public void initialize() {
        startTime = System.currentTimeMillis();
    }

    public MetricsSnapshot collect() {
        long totalSent = store.getTotalSent();
        long totalSuccess = store.getTotalSuccess();
        long totalFailed = store.getTotalFailed();
        double errorRate = totalSent > 0 ? (double) totalFailed / totalSent * 100 : 0;
        double currentTps = store.calculateCurrentTps();

        long p50Ms = 0, p95Ms = 0, p99Ms = 0;

        List<RequestResult> samples = store.getSamples();
        if (!samples.isEmpty()) {
            List<Long> latencies = samples.stream()
                    .map(RequestResult::getLatencyMs)
                    .sorted()
                    .collect(Collectors.toList());

            p50Ms = percentile(latencies, 0.50);
            p95Ms = percentile(latencies, 0.95);
            p99Ms = percentile(latencies, 0.99);
        }

        long elapsedSeconds = (System.currentTimeMillis() - startTime) / 1000;

        return MetricsSnapshot.builder()
                .totalSent(totalSent)
                .totalSuccess(totalSuccess)
                .totalFailed(totalFailed)
                .currentTps(currentTps)
                .p50Ms(p50Ms)
                .p95Ms(p95Ms)
                .p99Ms(p99Ms)
                .errorRate(errorRate)
                .status(store.getStatus())
                .elapsedSeconds(elapsedSeconds)
                .build();
    }

    private long percentile(List<Long> sortedValues, double percentile) {
        if (sortedValues.isEmpty()) return 0;
        int index = (int) Math.ceil(percentile * sortedValues.size()) - 1;
        return sortedValues.get(Math.max(0, index));
    }
}
