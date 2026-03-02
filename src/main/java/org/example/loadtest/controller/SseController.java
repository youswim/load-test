package org.example.loadtest.controller;

import lombok.RequiredArgsConstructor;
import org.example.loadtest.agent.ScenarioOrchestratorAgent;
import org.example.loadtest.model.MetricsSnapshot;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

@RestController
@RequestMapping("/api/test")
@RequiredArgsConstructor
public class SseController {
    private final ScenarioOrchestratorAgent orchestrator;

    @GetMapping(value = "/metrics/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<MetricsSnapshot> metricsStream() {
        return Flux.create(sink -> {
            orchestrator.subscribe(sink);
            sink.onDispose(() -> orchestrator.unsubscribe(sink));
        });
    }
}
