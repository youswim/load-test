package org.example.loadtest.agent;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsOptions;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.springframework.stereotype.Component;
import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

@Slf4j
@Component
@RequiredArgsConstructor
public class KafkaLagMonitorAgent {
    private final AdminClient adminClient;

    public Map<Integer, Long> getLag(String topic, String consumerGroup) {
        if (topic == null || topic.isBlank() || consumerGroup == null || consumerGroup.isBlank()) {
            return new HashMap<>();
        }

        try {
            // Get consumer group offsets
            var offsetsMap = adminClient.listConsumerGroupOffsets(consumerGroup).partitionsToOffsetAndMetadata().get();

            // Get topic end offsets
            Set<TopicPartition> partitions = offsetsMap.keySet().stream()
                    .filter(tp -> tp.topic().equals(topic))
                    .collect(Collectors.toSet());

            if (partitions.isEmpty()) {
                return new HashMap<>();
            }

            var endOffsetsMap = adminClient.listOffsets(
                    partitions.stream()
                            .collect(Collectors.toMap(tp -> tp, tp -> OffsetSpec.latest()))
            ).all().get();

            Map<Integer, Long> lagByPartition = new HashMap<>();
            for (TopicPartition tp : partitions) {
                if (tp.topic().equals(topic)) {
                    long consumerOffset = offsetsMap.get(tp).offset();
                    long endOffset = endOffsetsMap.get(tp).offset();
                    long lag = Math.max(0, endOffset - consumerOffset);
                    lagByPartition.put(tp.partition(), lag);
                }
            }

            return lagByPartition;
        } catch (ExecutionException | InterruptedException ex) {
            log.warn("Failed to retrieve consumer lag for topic: {} group: {}", topic, consumerGroup, ex);
            return new HashMap<>();
        }
    }
}
