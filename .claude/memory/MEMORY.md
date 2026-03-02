# Kafka Load Testing Tool - Project Memory

## Project Overview
Spring Boot 4.0.3 + Java 25 **Kafka** load testing tool with Thymeleaf UI and real-time SSE metrics.
- **Kafka-specific** (no HTTP) — produces messages to Kafka topics
- UI for topic, headers (key-value), payload (JSON), virtual users, ramp-up, duration, timeout
- Consumer Lag monitoring via AdminClient (listConsumerGroupOffsets + listOffsets)
- Real-time metrics via SSE + Flux<ServerSentEvent<MetricsSnapshot>>

## Architecture
- **Kafka Producer**: KafkaTemplate (async non-blocking, ProducerRecord headers)
- **Server**: Spring WebMVC + Tomcat (port 8080)
- **Load Generation**: Flux.interval (ramp-up → steady-state)
- **Metrics**: SSE + Flux sink broadcasting (1 sec interval)
- **Thread Safety**: Lock-free (AtomicLong, ConcurrentLinkedQueue, CopyOnWriteArrayList)
- **Sampling**: 50,000 max latency samples for percentile calculation

## Completed (20 files)
### 1. Build & Config (3 files)
- `build.gradle`: spring-boot-starter-web, webflux, thymeleaf, spring-kafka, lombok
- `application.yaml`: Server 8080, kafka bootstrap-servers, thymeleaf cache=false
- `LoadTestApplication.java`: Fixed main() to public static

### 2. Models (5 files)
- `model/TestStatus.java`: IDLE, RUNNING, STOPPING, STOPPED, FAILED
- `model/KafkaTestConfig.java`: topic, consumerGroup, virtualUsers, rampUpSeconds, durationSeconds, timeoutMs, acks, headers(Map), payload, dynamicPayload
- `model/RequestResult.java`: success, latencyMs, errorMessage, partition, offset
- `model/MetricsSnapshot.java`: totalSent, totalSuccess, totalFailed, currentTps, p50/p95/p99Ms, errorRate, partitionLag(Map<Integer,Long>), totalLag, status, elapsedSeconds
- `model/TestReport.java`: config, startTime, endTime, finalSnapshot, outcome(PASS/PARTIAL/FAIL)

### 3. Storage (1 file)
- `store/InMemoryTestStore.java`: Atomic counters, ConcurrentLinkedQueue samples (max 50k), TPS window (1sec), TestStatus, KafkaTestConfig reference

### 4. Config (1 file)
- `config/KafkaProducerConfig.java`: ProducerFactory bean, KafkaTemplate bean, AdminClient bean (for lag monitoring)

### 5. Agents (6 files)
- `agent/KafkaRequestExecutorAgent.java`: Async KafkaTemplate.send(), ProducerRecord headers injection, latency recording
- `agent/KafkaLoadGeneratorAgent.java`: Flux.interval ramp-up/steady, Disposable subscription, start()/stop()
- `agent/MetricsCollectorAgent.java`: P50/P95/P99 percentile from samples, MetricsSnapshot builder
- `agent/KafkaLagMonitorAgent.java`: AdminClient offset lookup, lag calculation, empty Map fallback
- `agent/ResultReporterAgent.java`: TestReport generation, error rate thresholds (<1%=PASS, 1-5%=PARTIAL, >5%=FAIL)
- `agent/ScenarioOrchestratorAgent.java`: Lifecycle orchestration, CopyOnWriteArrayList<FluxSink> subscribers, 1sec ScheduledExecutorService broadcaster

### 6. Controllers (3 files)
- `controller/UiController.java`: GET /, GET /result (Thymeleaf views)
- `controller/TestApiController.java`: POST /api/test/start, GET /api/test/status, POST /api/test/stop, GET /api/test/result
- `controller/SseController.java`: GET /api/test/metrics/stream (text/event-stream, Flux<MetricsSnapshot>)

### 7. Thymeleaf UI (2 files)
- `templates/index.html`: 2-column (form + metrics)
  - Left: topic, consumer group, VU, ramp-up, duration, timeout, acks, dynamic headers, JSON payload textarea
  - Right: real-time TPS chart (chart.js), metric cards (TPS, success/failed, percentiles), partition lag table
- `templates/result.html`: Final report (config table, metrics cards, latency percentiles, outcome badge)

## Running
```bash
# Start Kafka (Docker)
docker run -p 9092:9092 apache/kafka:latest

# Build and run
./gradlew bootRun

# Visit http://localhost:8080
# Configure topic, consumer group, headers, payload
# Click Start → watch real-time metrics (TPS, lag)
# View final report at /result
```

## Key Design Decisions
- ProducerRecord headers for custom metadata (not Spring properties)
- Flux.interval for load generation (simpler than thread pools)
- AdminClient for consumer lag (no external monitoring tool)
- Error rate thresholds: <1% = PASS, 1-5% = PARTIAL, >5% = FAIL
- Graceful fallback: empty Map if consumerGroup is null/blank
- CopyOnWriteArrayList for thread-safe subscriber management in SSE broadcasting

## Common Issues & Fixes
- KafkaRequestExecutorAgent records results via whenComplete() callback (not return type)
- AdminClient must be closed eventually (currently kept as @Bean singleton)
- KafkaLagMonitorAgent returns empty Map on any error (no test interruption)
- Load generator uses Flux.interval with variable interval for accurate VU/sec rate
