package org.example.loadtest.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import java.util.Map;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class MetricsSnapshot {
    private long totalSent;
    private long totalSuccess;
    private long totalFailed;
    private double currentTps;
    private long p50Ms;
    private long p95Ms;
    private long p99Ms;
    private double errorRate;
    @JsonProperty("partitionLag")
    private Map<Integer, Long> partitionLag;
    private long totalLag;
    private TestStatus status;
    private long elapsedSeconds;
}
