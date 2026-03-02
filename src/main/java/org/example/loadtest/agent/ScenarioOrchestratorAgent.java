package org.example.loadtest.agent;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.loadtest.model.KafkaTestConfig;
import org.example.loadtest.model.MetricsSnapshot;
import org.example.loadtest.model.TestStatus;
import org.example.loadtest.store.InMemoryTestStore;
import org.springframework.stereotype.Component;
import reactor.core.publisher.FluxSink;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

@Slf4j
@Component
@RequiredArgsConstructor
public class ScenarioOrchestratorAgent {
    private final InMemoryTestStore store;
    private final KafkaLoadGeneratorAgent loadGenerator;
    private final MetricsCollectorAgent metricsCollector;
    private final KafkaLagMonitorAgent lagMonitor;

    private final CopyOnWriteArrayList<FluxSink<MetricsSnapshot>> subscribers = new CopyOnWriteArrayList<>();
    private ScheduledExecutorService metricsScheduler;

    public void start(KafkaTestConfig config) {
        store.reset();
        store.setConfig(config);
        store.setStatus(TestStatus.RUNNING);
        metricsCollector.initialize();

        // Start metrics broadcaster
        startMetricsBroadcaster();

        // Start load generation
        loadGenerator.start(config);

        // Schedule stop after test duration + ramp-up
        long totalDurationMs = (long) (config.getRampUpSeconds() + config.getDurationSeconds()) * 1000;
        new Thread(() -> {
            try {
                Thread.sleep(totalDurationMs);
                stop();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }).start();
    }

    public void stop() {
        loadGenerator.stop();
        store.setStatus(TestStatus.STOPPED);
        if (metricsScheduler != null) {
            metricsScheduler.shutdown();
        }
        log.info("Test stopped");
    }

    private void startMetricsBroadcaster() {
        metricsScheduler = Executors.newScheduledThreadPool(1, r -> {
            Thread t = new Thread(r, "metrics-broadcaster");
            t.setDaemon(true);
            return t;
        });

        metricsScheduler.scheduleAtFixedRate(
                this::broadcastMetrics,
                0,
                1,
                TimeUnit.SECONDS
        );
    }

    private void broadcastMetrics() {
        MetricsSnapshot snapshot = metricsCollector.collect();

        // Add partition lag
        KafkaTestConfig config = store.getConfig();
        if (config != null) {
            var lag = lagMonitor.getLag(config.getTopic(), config.getConsumerGroup());
            snapshot.setPartitionLag(lag);
            snapshot.setTotalLag(lag.values().stream().mapToLong(Long::longValue).sum());
        }

        // Broadcast to all subscribers
        for (FluxSink<MetricsSnapshot> sink : subscribers) {
            try {
                sink.next(snapshot);
            } catch (Exception e) {
                log.warn("Error broadcasting metrics to subscriber", e);
                subscribers.remove(sink);
            }
        }
    }

    public void subscribe(FluxSink<MetricsSnapshot> sink) {
        subscribers.add(sink);
    }

    public void unsubscribe(FluxSink<MetricsSnapshot> sink) {
        subscribers.remove(sink);
    }
}
