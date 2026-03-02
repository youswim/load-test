# Kafka Load Testing Tool

## Project Overview
Spring Boot 4.0.3 + Java 25 **Kafka** 부하 테스트 도구.
- Kafka 토픽에 메시지를 발행하여 subscriber 서비스를 부하 테스트
- Thymeleaf UI + 실시간 SSE 메트릭 (TPS, 레이턴시 퍼센타일, Consumer Lag)
- `./gradlew bootRun` → `http://localhost:8080`

## Architecture
- **Kafka Producer**: `KafkaTemplate` (async, `ProducerRecord` 헤더 삽입)
- **Server**: Spring WebMVC + Tomcat (port 8080)
- **Load Generation**: `Flux.interval` (ramp-up → steady-state)
- **Metrics Broadcasting**: SSE + `FluxSink` (1초 간격 브로드캐스트)
- **Thread Safety**: Lock-free (`AtomicLong`, `ConcurrentLinkedQueue`, `CopyOnWriteArrayList`)
- **Latency Sampling**: 최대 50,000개 샘플로 P50/P95/P99 계산

## Package Structure
```
org.example.loadtest
├── LoadTestApplication.java
├── model/
│   ├── TestStatus.java          # IDLE, RUNNING, STOPPING, STOPPED, FAILED
│   ├── KafkaTestConfig.java     # topic, consumerGroup, virtualUsers, rampUpSeconds,
│   │                            # durationSeconds, timeoutMs, acks, headers(Map), payload
│   ├── RequestResult.java       # success, latencyMs, errorMessage, partition, offset
│   ├── MetricsSnapshot.java     # TPS, 퍼센타일, errorRate, partitionLag(Map), totalLag
│   ├── TestReport.java          # 최종 보고서 (outcome: PASS/PARTIAL/FAIL)
│   └── TestPreset.java          # name, headers(Map), payload
├── store/
│   └── InMemoryTestStore.java   # @Component, 단일 진실 공급원
├── config/
│   ├── KafkaProducerConfig.java # ProducerFactory, KafkaTemplate, AdminClient @Bean
│   └── PresetProperties.java    # @ConfigurationProperties(prefix="load-test")
├── agent/
│   ├── KafkaRequestExecutorAgent.java   # send() → whenComplete() → store.recordResult()
│   ├── KafkaLoadGeneratorAgent.java     # Flux.interval, Disposable, start()/stop()
│   ├── MetricsCollectorAgent.java       # store 읽기, 퍼센타일 계산
│   ├── KafkaLagMonitorAgent.java        # AdminClient lag 조회, fallback=빈 Map
│   ├── ResultReporterAgent.java         # TestReport 생성
│   └── ScenarioOrchestratorAgent.java  # 라이프사이클 조율, SSE 구독자 관리
└── controller/
    ├── UiController.java        # GET /, GET /result
    ├── TestApiController.java   # POST /api/test/start, GET /api/test/{status,result,topics,presets}
    └── SseController.java       # GET /api/test/metrics/stream (text/event-stream)
```

## Key APIs
| Method | URL | 설명 |
|--------|-----|------|
| POST | `/api/test/start` | 테스트 시작 (body: KafkaTestConfig JSON) |
| POST | `/api/test/stop` | 테스트 중지 |
| GET | `/api/test/status` | 현재 상태 |
| GET | `/api/test/result` | 최종 보고서 |
| GET | `/api/test/topics` | Kafka 토픽 목록 (내부 토픽 제외) |
| GET | `/api/test/presets` | application.yaml 프리셋 목록 |
| GET | `/api/test/metrics/stream` | SSE 실시간 메트릭 스트림 |

## Configuration (application.yaml)
```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092   # ← 환경에 맞게 수정

load-test:
  presets:
    - name: "프리셋 이름"
      headers:
        Content-Type: application/json
        X-Custom-Header: value
      payload: '{"key": "value"}'
```

## Key Design Decisions
- `ProducerRecord` 헤더로 커스텀 메타데이터 삽입 (Spring Kafka 속성 아님)
- `Flux.interval`으로 부하 생성 (스레드 풀보다 단순)
- `AdminClient`로 Consumer Lag 계산 (외부 모니터링 도구 불필요)
- consumerGroup 미입력 시 Lag 조회 스킵 (graceful fallback)
- error rate: `<1%` = PASS, `1~5%` = PARTIAL, `>5%` = FAIL

## Common Pitfalls
- `KafkaRequestExecutorAgent`: 결과는 반환값이 아닌 `whenComplete()` 콜백에서 기록
- `AdminClient`: `@Bean` 싱글톤으로 유지 (매번 생성 금지)
- `webflux` + `web` 공존: Netty가 아닌 Tomcat으로 구동됨 (`starter-web`이 우선)
- `spring-boot-starter-web` 사용 (`webmvc` artifact는 Boot 4.x에서 변경됨)

## Memory Files (`.claude/memory/`)
상세 메모리는 Git으로 관리되는 `.claude/memory/` 폴더에 있습니다.
- `MEMORY.md` — 아키텍처·파일 목록·설계 결정 상세
- `IMPLEMENTATION_PLAN.md` — 구현 계획 원본 (한국어)

### 새 컴퓨터에서 auto-memory 동기화
`git pull` 후 아래 명령으로 Claude auto-memory 경로에 복사합니다.

**macOS/Linux:**
```bash
HASH=$(python3 -c "import hashlib; print(hashlib.md5(b'$(pwd)').hexdigest()[:8])")
# 또는 직접 경로 확인: ls ~/.claude/projects/
cp -r .claude/memory/ ~/.claude/projects/$(ls ~/.claude/projects/ | grep $(basename $(pwd)))/memory/
```

**Windows (PowerShell):**
```powershell
# 1. 경로 확인
ls "$env:USERPROFILE\.claude\projects\"
# 2. 해당 프로젝트 폴더에 복사
Copy-Item -Recurse .claude\memory\ "$env:USERPROFILE\.claude\projects\{프로젝트폴더}\memory\"
```

> **memory 수정 시**: `.claude/memory/`를 수정하고 `git commit` 하면 모든 컴퓨터에 반영됩니다.
