package org.example.loadtest.agent;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.loadtest.model.KafkaTestConfig;
import org.example.loadtest.store.InMemoryTestStore;
import org.springframework.stereotype.Component;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import java.time.Duration;

@Slf4j
@Component
@RequiredArgsConstructor
public class KafkaLoadGeneratorAgent {
    private final KafkaRequestExecutorAgent requestExecutor;
    private final InMemoryTestStore store;
    private Disposable subscription;

    public void start(KafkaTestConfig config) {
        int virtualUsers = config.getVirtualUsers();
        int rampUpSeconds = config.getRampUpSeconds();
        int durationSeconds = config.getDurationSeconds();

        // Messages per second = virtual users
        long rampUpMessages = (long) virtualUsers * rampUpSeconds;
        long steadyMessages = (long) virtualUsers * durationSeconds;

        subscription = Flux.concat(
                // Ramp-up phase
                generateRampUp(config, rampUpMessages, rampUpSeconds),
                // Steady phase
                generateSteady(config, steadyMessages, durationSeconds)
        ).subscribe(
                msg -> requestExecutor.executeRequest(config),
                ex -> log.error("Load generation error", ex),
                () -> log.info("Load generation completed")
        );
    }

    public void stop() {
        if (subscription != null && !subscription.isDisposed()) {
            subscription.dispose();
        }
    }

    private Flux<Long> generateRampUp(KafkaTestConfig config, long totalMessages, int seconds) {
        if (seconds <= 0) return Flux.empty();

        long messagesPerSecond = Math.max(1, totalMessages / seconds);
        long intervalMs = 1000 / messagesPerSecond;

        return Flux.interval(Duration.ofMillis(Math.max(1, intervalMs)))
                .take(totalMessages);
    }

    private Flux<Long> generateSteady(KafkaTestConfig config, long totalMessages, int seconds) {
        if (seconds <= 0) return Flux.empty();

        long messagesPerSecond = config.getVirtualUsers();
        long intervalMs = 1000 / messagesPerSecond;

        return Flux.interval(Duration.ofMillis(Math.max(1, intervalMs)))
                .take(totalMessages);
    }
}
