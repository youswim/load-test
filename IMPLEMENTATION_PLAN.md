# Kafka 부하테스트 도구 구현 계획

## Context
Kafka subscriber 서비스를 부하 테스트하기 위한 Spring Boot 도구를 처음부터 구현한다.
현재 master 브랜치는 LoadTestApplication.java 단 하나만 존재하는 초기 상태.

### 사용자 요구사항
- Kafka 전용 (HTTP 기능 없음)
- 대상 토픽, 헤더(key-value), 페이로드(JSON) UI에서 지정
- Kafka 브로커 주소는 application.yaml에서 설정
- Consumer Lag 실시간 모니터링 포함 (Consumer Group 이름 UI 입력)

---

## 구현할 파일 목록 (20개)

### 1단계: 빌드 & 설정 (3개)
- `build.gradle` — web, webflux, thymeleaf, spring-kafka, lombok 추가
- `src/main/resources/application.yaml` — kafka bootstrap-servers, server port, thymeleaf 설정
- `src/main/java/org/example/loadtest/LoadTestApplication.java` — main() public 수정

### 2단계: 모델 (5개)
- `model/TestStatus.java` — IDLE, RUNNING, STOPPING, STOPPED, FAILED
- `model/KafkaTestConfig.java` — topic, consumerGroup, virtualUsers, rampUpSeconds, durationSeconds, timeoutMs, acks, headers(Map), payload, dynamicPayload
- `model/RequestResult.java` — success, latencyMs, errorMessage, partition, offset
- `model/MetricsSnapshot.java` — totalSent, totalSuccess, totalFailed, currentTps, p50/p95/p99Ms, errorRate, partitionLag(Map<Integer,Long>), totalLag, status, elapsedSeconds
- `model/TestReport.java` — config, startTime, endTime, finalSnapshot, outcome(PASS/PARTIAL/FAIL)

### 3단계: 스토어 (1개)
- `store/InMemoryTestStore.java` — AtomicLong 카운터, ConcurrentLinkedQueue 샘플(최대 50k), TPS 슬라이딩 윈도우(1초), AtomicReference<TestStatus>, AtomicReference<KafkaTestConfig>

### 4단계: 설정 (1개)
- `config/KafkaProducerConfig.java` — ProducerFactory + KafkaTemplate Bean (bootstrap-servers는 application.yaml에서 주입). KafkaAdmin Bean (AdminClient용)

### 5단계: 에이전트 (5개)
- `agent/KafkaRequestExecutorAgent.java` — KafkaTemplate.send() 비동기 발행, ProducerRecord에 커스텀 헤더 삽입, 성공/실패 결과를 InMemoryTestStore에 기록
- `agent/KafkaLoadGeneratorAgent.java` — Flux.interval 기반 램프업→스테디 부하 생성 (VU = 초당 메시지 수). start()/stop() 메서드, Disposable 보관
- `agent/MetricsCollectorAgent.java` — store에서 읽어 TPS, P50/P95/P99 계산, MetricsSnapshot 생성
- `agent/KafkaLagMonitorAgent.java` — AdminClient로 consumer group offset + end offset 조회 → lag 계산. consumer group 미설정 시 빈 Map 반환 (fallback)
- `agent/ResultReporterAgent.java` — 테스트 종료 시 TestReport 생성. error rate <1% → PASS, 1~5% → PARTIAL, >5% → FAIL
- `agent/ScenarioOrchestratorAgent.java` — start/stop 조율, CopyOnWriteArrayList<FluxSink<MetricsSnapshot>> 관리, 1초 ScheduledExecutorService로 MetricsSnapshot 브로드캐스트

### 6단계: 컨트롤러 (3개)
- `controller/UiController.java` — GET / (index 뷰), GET /result (result 뷰)
- `controller/TestApiController.java` — POST /api/test/start, GET /api/test/status, POST /api/test/stop, GET /api/test/result
- `controller/SseController.java` — GET /api/test/metrics/stream (text/event-stream)

### 7단계: Thymeleaf UI (2개)
- `templates/index.html` — 2열 레이아웃
  - 왼쪽: 설정 폼 (토픽, Consumer Group, VU, 램프업, 시간, 타임아웃, acks, 헤더 동적 추가/삭제, JSON 페이로드)
  - 오른쪽: 실시간 메트릭 (TPS 차트, 성공/실패 카드, P50/P95/P99 카드, Consumer Lag 표시)
- `templates/result.html` — 최종 보고서 (메트릭 카드, 응답시간 히스토그램, Lag 그래프, PASS/PARTIAL/FAIL 배지)

---

## 핵심 구현 세부사항

### KafkaProducerConfig
```yaml
# application.yaml
server:
  port: 8080
spring:
  application:
    name: kafka-load-test
  thymeleaf:
    cache: false
  kafka:
    bootstrap-servers: localhost:9092
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.apache.kafka.common.serialization.StringSerializer
      acks: "1"
      batch-size: 65536
      properties:
        linger.ms: 5
```

### KafkaRequestExecutorAgent 핵심 로직
```java
// 헤더는 ProducerRecord에 직접 추가
ProducerRecord<String, String> record = new ProducerRecord<>(topic, null, key, payload);
config.getHeaders().forEach((k, v) ->
    record.headers().add(new RecordHeader(k, v.getBytes(UTF_8))));
// 비동기 발행 → CompletableFuture → 결과 기록
kafkaTemplate.send(record).whenComplete((result, ex) -> { ... });
```

### KafkaLagMonitorAgent fallback 처리
- consumerGroup이 null/빈 문자열이면 즉시 빈 Map 반환
- AdminClient 호출 실패 시 catch + log.warn + 빈 Map 반환 (테스트 중단 없음)
- AdminClient는 @Bean으로 주입 (매번 생성 X)

### SSE 브로드캐스트 패턴
```java
// ScenarioOrchestratorAgent
private final CopyOnWriteArrayList<FluxSink<MetricsSnapshot>> subscribers = new CopyOnWriteArrayList<>();
// 1초마다 실행
void broadcastMetrics() {
    MetricsSnapshot snapshot = metricsCollector.collect();
    Map<Integer, Long> lag = lagMonitor.getLag(config.getTopic(), config.getConsumerGroup());
    // snapshot에 lag 병합 후 전송
    subscribers.forEach(sink -> sink.next(snapshot));
}
```

### UI SSE 수신 패턴 (index.html)
```javascript
const es = new EventSource('/api/test/metrics/stream');
es.onmessage = (e) => {
    const data = JSON.parse(e.data);
    updateTpsChart(data.currentTps);
    updateCards(data);
    updateLag(data.partitionLag);
};
```

---

## 주의사항
1. **Spring Boot 4.x**: `spring-boot-starter-webmvc` → `spring-boot-starter-web` 으로 변경 필요 (artifact ID 변경됨)
2. **webflux + web 공존**: Tomcat은 `starter-web`이 제공. webflux는 Flux 타입/Reactor 연산자 사용 목적으로만 추가 (Netty로 전환되지 않음)
3. **KafkaTemplate acks 동적 변경**: UI에서 선택한 acks를 테스트 시작 시 적용하려면 새 ProducerFactory를 생성해야 함 → 일단 application.yaml 기본값 사용
4. **AdminClient**: Spring의 KafkaAdmin에서 `admin.getAdminClient()` 또는 직접 `AdminClient.create(props)`로 생성. 종료 시 close() 호출

---

## 검증 방법
1. `./gradlew bootRun` 으로 애플리케이션 시작
2. `http://localhost:8080` 접속
3. Kafka 토픽 이름, VU 수, 헤더, 페이로드 입력
4. Consumer Group ID 입력 (Lag 모니터링)
5. 시작 버튼 클릭 → 실시간 TPS 차트, Consumer Lag 확인
6. 테스트 완료 후 `/result` 페이지에서 최종 보고서 확인

로컬 Kafka가 없는 경우:
```bash
docker run -p 9092:9092 apache/kafka:latest
```

---

## 구현 완료 상태

### ✅ 완료된 파일들
- [x] build.gradle
- [x] application.yaml
- [x] LoadTestApplication.java
- [x] model/TestStatus.java
- [x] model/KafkaTestConfig.java
- [x] model/RequestResult.java
- [x] model/MetricsSnapshot.java
- [x] model/TestReport.java
- [x] store/InMemoryTestStore.java (@Component 추가됨)
- [x] config/KafkaProducerConfig.java
- [x] agent/KafkaRequestExecutorAgent.java
- [x] agent/KafkaLoadGeneratorAgent.java
- [x] agent/MetricsCollectorAgent.java
- [x] agent/KafkaLagMonitorAgent.java
- [x] agent/ResultReporterAgent.java
- [x] agent/ScenarioOrchestratorAgent.java
- [x] controller/UiController.java
- [x] controller/TestApiController.java
- [x] controller/SseController.java
- [x] templates/index.html
- [x] templates/result.html

**빌드 상태**: ✅ BUILD SUCCESSFUL
