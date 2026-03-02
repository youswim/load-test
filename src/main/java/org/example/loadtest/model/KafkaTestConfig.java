package org.example.loadtest.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import java.util.Map;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class KafkaTestConfig {
    private String topic;
    private String consumerGroup;
    private int virtualUsers;
    private int rampUpSeconds;
    private int durationSeconds;
    private int timeoutMs;
    private String acks;
    private Map<String, String> headers;
    private String payload;
    private boolean dynamicPayload;
}
