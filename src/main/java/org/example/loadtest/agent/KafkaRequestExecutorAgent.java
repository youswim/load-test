package org.example.loadtest.agent;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.example.loadtest.model.KafkaTestConfig;
import org.example.loadtest.model.RequestResult;
import org.example.loadtest.store.InMemoryTestStore;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.UUID;

@Slf4j
@Component
@RequiredArgsConstructor
public class KafkaRequestExecutorAgent {
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final InMemoryTestStore store;

    public void executeRequest(KafkaTestConfig config) {
        String key = UUID.randomUUID().toString();
        String payload = config.getPayload();

        ProducerRecord<String, String> record = new ProducerRecord<>(
                config.getTopic(),
                null,
                key,
                payload
        );

        // Add custom headers
        if (config.getHeaders() != null) {
            for (Map.Entry<String, String> entry : config.getHeaders().entrySet()) {
                record.headers().add(
                        new RecordHeader(
                                entry.getKey(),
                                entry.getValue().getBytes(StandardCharsets.UTF_8)
                        )
                );
            }
        }

        long startTime = System.currentTimeMillis();

        kafkaTemplate.send(record).whenComplete((result, ex) -> {
            long latency = System.currentTimeMillis() - startTime;
            if (ex != null) {
                log.warn("Failed to send message to topic: {}", config.getTopic(), ex);
                store.recordResult(
                        RequestResult.builder()
                                .success(false)
                                .latencyMs(latency)
                                .errorMessage(ex.getMessage())
                                .partition(-1)
                                .offset(-1)
                                .build()
                );
            } else {
                store.recordResult(
                        RequestResult.builder()
                                .success(true)
                                .latencyMs(latency)
                                .partition(result.getRecordMetadata().partition())
                                .offset(result.getRecordMetadata().offset())
                                .build()
                );
            }
        });
    }
}
