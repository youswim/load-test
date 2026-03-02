package org.example.loadtest.controller;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.example.loadtest.agent.MetricsCollectorAgent;
import org.example.loadtest.agent.ResultReporterAgent;
import org.example.loadtest.agent.ScenarioOrchestratorAgent;
import org.example.loadtest.model.KafkaTestConfig;
import org.example.loadtest.model.TestStatus;
import org.example.loadtest.store.InMemoryTestStore;
import org.springframework.web.bind.annotation.*;
import java.time.LocalDateTime;

@Slf4j
@RestController
@RequestMapping("/api/test")
@RequiredArgsConstructor
public class TestApiController {
    private final InMemoryTestStore store;
    private final ScenarioOrchestratorAgent orchestrator;
    private final MetricsCollectorAgent metricsCollector;
    private final ResultReporterAgent resultReporter;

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
}
