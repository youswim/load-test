package org.example.loadtest.agent;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.loadtest.model.KafkaTestConfig;
import org.example.loadtest.model.MetricsSnapshot;
import org.example.loadtest.model.TestReport;
import org.example.loadtest.store.InMemoryTestStore;
import org.springframework.stereotype.Component;
import java.time.LocalDateTime;

@Slf4j
@Component
@RequiredArgsConstructor
public class ResultReporterAgent {
    private final InMemoryTestStore store;
    private LocalDateTime testStartTime;

    public void setStartTime(LocalDateTime startTime) {
        this.testStartTime = startTime;
    }

    public TestReport generateReport(MetricsSnapshot finalSnapshot) {
        KafkaTestConfig config = store.getConfig();
        double errorRate = finalSnapshot.getErrorRate();

        String outcome;
        if (errorRate < 1.0) {
            outcome = "PASS";
        } else if (errorRate <= 5.0) {
            outcome = "PARTIAL";
        } else {
            outcome = "FAIL";
        }

        return TestReport.builder()
                .config(config)
                .startTime(testStartTime)
                .endTime(LocalDateTime.now())
                .finalSnapshot(finalSnapshot)
                .outcome(outcome)
                .build();
    }
}
