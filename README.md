# Kafka Load Testing Tool

Kafka 토픽에 메시지를 발행하여 subscriber 서비스를 부하 테스트하는 도구입니다.
Spring Boot 4.0.3 + Java 25 기반의 웹 UI를 제공하며, 실시간 TPS·레이턴시·Consumer Lag 메트릭을 확인할 수 있습니다.

---

## 주요 기능

- **실시간 메트릭**: TPS, P50/P95/P99 레이턴시, 에러율을 SSE로 1초마다 스트리밍
- **Consumer Lag 모니터링**: AdminClient로 파티션별 Lag을 조회 (외부 도구 불필요)
- **커스텀 헤더/페이로드**: 요청마다 임의 HTTP-like 헤더와 JSON 페이로드 삽입
- **프리셋 관리**: `application.yaml`에 헤더+페이로드 조합을 미리 정의해 UI에서 선택
- **부하 프로파일**: Virtual Users + Ramp-up 시간으로 점진적 부하 생성
- **최종 보고서**: PASS / PARTIAL / FAIL 판정 (`/result` 페이지)

---

## 기술 스택

| 항목 | 내용 |
|------|------|
| Runtime | Java 25 |
| Framework | Spring Boot 4.0.3 |
| Kafka Client | Spring Kafka (KafkaTemplate + AdminClient) |
| UI | Thymeleaf + Chart.js |
| 부하 생성 | Project Reactor `Flux.interval` |
| 실시간 스트리밍 | Server-Sent Events (SSE) |
| 서버 | Tomcat (port 8080) |

---

## 빠른 시작

### 1. Kafka 실행

```bash
# Docker로 단일 노드 Kafka 실행
docker run -d --name kafka -p 9092:9092 apache/kafka:latest
```

또는 기존 Kafka 클러스터의 bootstrap-servers 주소를 사용하세요.

### 2. Kafka 주소 설정

`src/main/resources/application.yaml`에서 bootstrap-servers를 환경에 맞게 수정합니다.

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092   # ← 수정
```

### 3. 실행

```bash
./gradlew bootRun
```

브라우저에서 `http://localhost:8080` 접속.

---

## 사용 방법

### 테스트 설정 (UI)

| 필드 | 설명 |
|------|------|
| Topic | 메시지를 발행할 Kafka 토픽 이름 |
| Consumer Group | Lag 모니터링 대상 Consumer Group (선택) |
| Virtual Users | 동시 발행 스레드 수 (TPS ≈ VU / interval) |
| Ramp-up (초) | VU를 점진적으로 늘려가는 준비 시간 |
| Duration (초) | 총 테스트 지속 시간 |
| Timeout (ms) | 개별 send 타임아웃 |
| Acks | Kafka acks 설정 (`0`, `1`, `all`) |
| Headers | 커스텀 헤더 (key-value, 동적 추가) |
| Payload | 발행할 JSON 페이로드 |

### 프리셋 사용

자주 사용하는 헤더+페이로드 조합을 `application.yaml`에 등록하면 UI 드롭다운에서 바로 선택할 수 있습니다.

```yaml
load-test:
  presets:
    - name: "주문 생성 이벤트"
      headers:
        Content-Type: application/json
        X-Event-Type: order.created
      payload: '{"orderId": "ORDER-001", "amount": 99.99}'
    - name: "사용자 활동 로그"
      headers:
        Content-Type: application/json
        X-Event-Type: user.activity
      payload: '{"userId": "USER-123", "action": "click"}'
```

---

## API 레퍼런스

| Method | URL | 설명 |
|--------|-----|------|
| `POST` | `/api/test/start` | 테스트 시작 (body: KafkaTestConfig JSON) |
| `POST` | `/api/test/stop` | 테스트 중지 |
| `GET` | `/api/test/status` | 현재 상태 (`IDLE` / `RUNNING` / `STOPPING` / `STOPPED` / `FAILED`) |
| `GET` | `/api/test/result` | 최종 보고서 (JSON) |
| `GET` | `/api/test/topics` | Kafka 토픽 목록 (내부 토픽 제외) |
| `GET` | `/api/test/presets` | application.yaml 프리셋 목록 |
| `GET` | `/api/test/metrics/stream` | SSE 실시간 메트릭 스트림 |

**테스트 시작 요청 예시:**
```bash
curl -X POST http://localhost:8080/api/test/start \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "my-topic",
    "consumerGroup": "my-consumer-group",
    "virtualUsers": 10,
    "rampUpSeconds": 5,
    "durationSeconds": 60,
    "timeoutMs": 5000,
    "acks": "1",
    "headers": {"Content-Type": "application/json"},
    "payload": "{\"key\": \"value\"}"
  }'
```

---

## 판정 기준

| 판정 | 조건 |
|------|------|
| **PASS** | 에러율 < 1% |
| **PARTIAL** | 에러율 1% ~ 5% |
| **FAIL** | 에러율 > 5% |

---

## 프로젝트 구조

```
src/main/java/org/example/loadtest/
├── LoadTestApplication.java
├── model/
│   ├── TestStatus.java          # IDLE, RUNNING, STOPPING, STOPPED, FAILED
│   ├── KafkaTestConfig.java     # 테스트 파라미터
│   ├── RequestResult.java       # 개별 요청 결과
│   ├── MetricsSnapshot.java     # TPS, 퍼센타일, Lag 스냅샷
│   ├── TestReport.java          # 최종 보고서
│   └── TestPreset.java          # 프리셋 모델
├── store/
│   └── InMemoryTestStore.java   # Lock-free 공유 상태 저장소
├── config/
│   ├── KafkaProducerConfig.java # ProducerFactory, KafkaTemplate, AdminClient 빈
│   └── PresetProperties.java   # application.yaml 프리셋 바인딩
├── agent/
│   ├── KafkaRequestExecutorAgent.java   # 비동기 메시지 발행
│   ├── KafkaLoadGeneratorAgent.java     # Flux.interval 부하 생성
│   ├── MetricsCollectorAgent.java       # 퍼센타일 계산
│   ├── KafkaLagMonitorAgent.java        # Consumer Lag 조회
│   ├── ResultReporterAgent.java         # 보고서 생성
│   └── ScenarioOrchestratorAgent.java  # 전체 라이프사이클 조율
└── controller/
    ├── UiController.java        # GET /, GET /result
    ├── TestApiController.java   # REST API
    └── SseController.java       # SSE 스트림
```

---

## Claude Code 사용자를 위한 메모리 동기화

이 프로젝트는 Claude Code의 auto-memory 기능을 활용합니다.
`.claude/memory/` 폴더에 프로젝트 아키텍처·설계 결정·구현 패턴이 저장되어 있어, Claude가 컨텍스트를 유지한 채 개발을 이어갈 수 있습니다.

### 처음 clone 후 메모리 동기화 방법

`git clone` / `git pull` 후 아래 명령으로 Claude auto-memory 경로에 복사하세요.

**macOS / Linux:**
```bash
# Claude 프로젝트 목록 확인
ls ~/.claude/projects/

# 프로젝트 폴더에 메모리 복사 (폴더명은 위 목록에서 확인)
cp -r .claude/memory/ ~/.claude/projects/<프로젝트폴더명>/memory/
```

**Windows (PowerShell):**
```powershell
# Claude 프로젝트 목록 확인
ls "$env:USERPROFILE\.claude\projects\"

# 프로젝트 폴더에 메모리 복사 (폴더명은 위 목록에서 확인)
Copy-Item -Recurse .claude\memory\ "$env:USERPROFILE\.claude\projects\<프로젝트폴더명>\memory\"
```

> Claude Code를 한 번이라도 해당 프로젝트 디렉터리에서 실행하면 `~/.claude/projects/` 아래에 해당 프로젝트 폴더가 자동 생성됩니다.

### 메모리 파일 구조

| 파일 | 내용 |
|------|------|
| `.claude/memory/MEMORY.md` | 아키텍처, 파일 목록, 설계 결정, 알려진 이슈 |
| `.claude/memory/IMPLEMENTATION_PLAN.md` | 초기 구현 계획 (한국어) |

### 메모리 수정 방법

Claude가 대화 중에 메모리를 업데이트하면 `.claude/memory/` 파일이 변경됩니다.
변경 사항을 팀원과 공유하려면 커밋하세요.

```bash
git add .claude/memory/
git commit -m "chore: claude memory 업데이트"
git push
```

---

## 알려진 주의사항

- `application.yaml`의 bootstrap-servers IP가 예시 값(`192.168.55.195:29092`)으로 설정되어 있습니다. 반드시 본인 환경으로 변경하세요.
- `spring-boot-starter-web` + `webflux` 동시 사용 시 Netty가 아닌 Tomcat으로 구동됩니다 (`starter-web` 우선).
- AdminClient는 `@Bean` 싱글톤으로 유지되며, 매번 생성하면 연결 누수가 발생합니다.
- Consumer Group을 입력하지 않으면 Lag 조회를 건너뜁니다 (graceful fallback).
