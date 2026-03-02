package org.example.loadtest.controller;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.AdminClient;
import org.example.loadtest.agent.MetricsCollectorAgent;
import org.example.loadtest.agent.ResultReporterAgent;
import org.example.loadtest.agent.ScenarioOrchestratorAgent;
import org.example.loadtest.config.PresetProperties;
import org.example.loadtest.model.KafkaTestConfig;
import org.example.loadtest.model.TestPreset;
import org.example.loadtest.model.TestStatus;
import org.example.loadtest.store.InMemoryTestStore;
import org.springframework.web.bind.annotation.*;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

@Slf4j
@RestController
@RequestMapping("/api/test")
@RequiredArgsConstructor
public class TestApiController {
    private final InMemoryTestStore store;
    private final ScenarioOrchestratorAgent orchestrator;
    private final MetricsCollectorAgent metricsCollector;
    private final ResultReporterAgent resultReporter;
    private final AdminClient adminClient;
    private final PresetProperties presetProperties;

    @PostMapping("/start")
    public String start(@RequestBody KafkaTestConfig config) {
        if (store.getStatus() == TestStatus.RUNNING) {
            return "Test already running";
        }

        log.info("Starting test for topic: {}", config.getTopic());
        resultReporter.setStartTime(LocalDateTime.now());
        orchestrator.start(config);
        return "Test started";
    }

    @GetMapping("/status")
    public TestStatus getStatus() {
        return store.getStatus();
    }

    @PostMapping("/stop")
    public String stop() {
        orchestrator.stop();
        return "Test stopped";
    }

    @GetMapping("/result")
    public Object getResult() {
        var finalSnapshot = metricsCollector.collect();
        return resultReporter.generateReport(finalSnapshot);
    }

    @GetMapping("/presets")
    public List<TestPreset> getPresets() {
        return presetProperties.getPresets();
    }

    @GetMapping("/topics")
    public List<String> getTopics() {
        try {
            return adminClient.listTopics().names().get().stream()
                    .filter(name -> !name.startsWith("__"))   // 내부 토픽 제외
                    .sorted()
                    .collect(Collectors.toList());
        } catch (Exception e) {
            log.warn("Failed to list Kafka topics", e);
            return Collections.emptyList();
        }
    }
}
