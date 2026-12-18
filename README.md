# Async Event Platform

트래픽이 순간적으로 몰리는 선착순·응모 요청을 **SQS로 먼저 수용**하고, Spring Worker가 비동기로 처리한 뒤 결과와 지연 데이터를 분석 파이프라인으로 전달하는 이벤트 기반 플랫폼입니다.

이 프로젝트의 핵심은 아래와 같습니다.
> 요청을 동기 처리해 모두를 기다리게 하는 대신, 수용 계층과 처리 계층을 분리해 트래픽 급증을 큐로 완충하고 DynamoDB 조건부 쓰기로 정원 정합성과 멱등성을 지키는 것입니다.

[참고]
<br>
현재 코드는 Ingest를 enqueue-only로 단순화한 리팩토링 버전입니다. 
<br>
아래 G0~G3 수치는 리팩토링 전후 여러 단계에서 AWS 환경으로 측정한 기존 기록이며, AWS 계정 종료 후 현재 코드로 다시 측정한 값이 아닙니다. 따라서 새 성능 향상을 주장하지 않고 당시 관측 결과와 검증 범위를 구분해 적었습니다.

<br>

## 프로젝트 한눈에 보기

- `POST /api/events/{eventId}/apply`는 메시지를 SQS에 넣은 뒤 `202 Accepted + requestId`를 반환합니다.
- Worker는 SQS의 at-least-once 전달을 전제로 사용자·이벤트 단위 멱등성 키를 선점해 경쟁 중복 요청의 진입을 막습니다.
- 요청 상태는 `RECEIVED → QUEUED → PROCESSING → SUCCEEDED | REJECTED | FAILED_FINAL`로 전이합니다.
- 선착순 정원은 DynamoDB 조건부 차감으로 음수가 되지 않게 보호합니다.
- Worker는 처리 결과를 EventBridge 이벤트로 발행합니다. 당시 AWS 환경에서는 Firehose → S3 → Athena 경로로 지연과 처리 결과를 분석했습니다.
- 재시도 불가능한 실패는 즉시 DLQ로 격리하고, 일시 장애는 상태를 롤백한 뒤 visibility timeout을 조절해 재시도합니다.

<br>

## 아키텍처

```mermaid
flowchart LR
    Client["Client"] --> ALB["Application Load Balancer"]
    ALB --> Ingest["Ingest API<br/>Spring Boot"]
    Ingest -->|"202 + requestId"| Client
    Ingest -->|"ParticipationMessage"| MainQ[["SQS Standard Queue"]]

    MainQ --> Worker["Worker<br/>Spring Boot"]
    MainQ -. "redrive" .-> DLQ[["SQS DLQ"]]
    Worker -->|"non-retryable"| DLQ

    Worker --> State[("DynamoDB<br/>request-state")]
    Worker --> Idempotency[("DynamoDB<br/>worker-idempotency")]
    Worker --> Capacity[("DynamoDB<br/>event-capacity")]

    Worker --> EventBridge["EventBridge"]
    EventBridge --> Firehose["Kinesis Data Firehose<br/>(historical deployment)"]
    Firehose --> S3[("S3 Data Lake")]
    S3 --> Athena["Athena"]

    GitHub["GitHub Actions<br/>OIDC"] --> ECR["ECR"]
    ECR --> ECS["ECS Fargate<br/>Ingest / Worker<br/>(historical deployment)"]
```

<br>

## 요청 처리 흐름

1. Ingest가 `requestId`와 `queuedAt`을 생성하고 SQS Main Queue에 메시지를 전송합니다.
2. SQS 전송에 성공하면 처리 완료를 기다리지 않고 `202 Accepted`를 반환합니다.
3. Worker가 `(eventId, userId)` 기반 키를 DynamoDB 조건부 쓰기로 선점합니다.
4. Worker가 요청 상태를 생성하고 `QUEUED → PROCESSING` 전이를 CAS로 선점합니다.
5. `FIRST_COME` 요청은 `capacityRemaining > 0` 조건으로 정원을 원자적으로 차감합니다.
6. 성공·정원 초과·최종 실패 상태를 기록하고 `ParticipationProcessed` 이벤트를 발행합니다.
7. 처리 가능한 일시 장애는 `PROCESSING → QUEUED`로 조건부 롤백해 재시도하고, 처리 불가능한 메시지는 DLQ로 격리합니다.

### 공정성의 정확한 범위

| 구분 | 보장 수준 | 근거 |
| --- | --- | --- |
| 정원 정합성 | 보장 | DynamoDB 조건부 차감으로 `capacityRemaining` 음수 방지 |
| 경쟁 중복 진입 방지 | 보장 | 서로 다른 `requestId`가 같은 `(eventId, userId)`로 경쟁할 때 멱등성 키를 조건부 선점 |
| 요청 전체의 exactly-once 처리 | 보장하지 않음 | 정원 차감과 최종 상태 기록이 단일 트랜잭션이 아니므로 별도 실패 구간 검증 필요 |
| 엄밀한 도착 순서 | 보장하지 않음 | Standard SQS와 병렬 Worker는 메시지 순서를 보장하지 않음 |

따라서 이 시스템의 선착순은 **도착순 근사 + 정원 정합성 보장**입니다. 엄밀한 순서가 필요하면 FIFO Queue의 MessageGroup 설계나 `queuedAt` 기준 배치 확정 같은 별도 설계가 필요합니다.

<br>

## 개선 전과 후

| 관심사 | 개선 전 | 현재 리팩토링 코드 | 효과와 트레이드오프 |
| --- | --- | --- | --- |
| Ingest 책임 | 멱등성·요청 상태 쓰기와 enqueue를 함께 수행 | SQS enqueue만 수행 | 수용 경로 단순화, 대신 상태 조회 가능 시점이 Worker 소비 이후로 늦어짐 |
| DynamoDB 접근 | 요청 수용 경로에서 여러 조건부 쓰기 수행 | 정상 수용 경로에서 DDB 쓰기 제거 | 외부 저장소 장애가 202 응답 경로에 미치는 영향 축소 |
| 처리 책임 | Ingest와 Worker에 분산 | 상태 전이·멱등성·정원 차감을 Worker로 이동 | 비동기 처리 책임을 한곳에서 관리 |
| 상태 경쟁 | 처리 주체가 분산돼 추론이 어려움 | `startedAt`까지 비교하는 CAS 롤백 | 오래된 재시도가 새 처리 상태를 덮어쓰는 위험 완화 |
| 실패 처리 | SQS 기본 redrive 의존도가 큼 | 실패 유형 분류, 지수 백오프, NON_RETRYABLE 즉시 DLQ | 재시도 가치가 없는 메시지의 반복 소비 방지 |
| 비밀 관리 | 과거 설정에 하드코딩 흔적 존재 | 현재 소스는 환경 변수와 GitHub Actions OIDC 사용 | 과거 JWT 서명 키는 폐기·회전 및 이력 정리 필요 |

<br>

## 부하 테스트 결과

수치는 기존 산출물에 기록된 값만 사용했습니다. 서로 다른 단계와 환경에서 수행했으므로 단계 간 수치를 동일 조건의 성능 비교로 해석하지 않습니다.

| 단계 | 당시 검증 목적과 조건 | 관측 결과 | 해석 범위 |
| --- | --- | --- | --- |
| G0 | Worker를 끈 상태의 60초 spike, SQS 흡수 확인 | 약 138,000 k6 HTTP 요청, 약 2,300 req/s, 실패율 0% | HTTP 수용과 QueueDepth 증가를 관찰한 결과이며, 138,000건 전체가 고유 신청 또는 SQS 메시지였다는 뜻은 아님 |
| G1 | Worker를 켠 상태의 2,000 VU spike | k6 집계 HTTP 238,637건, 약 2,165 req/s, 202 비율 100%, 집계 p95 약 963ms | 실행 스크립트의 로그인 등 다른 호출이 포함될 수 있어 endpoint별 원시 결과 없이는 Ingest 요청 수로 단정하지 않음 |
| G1 E2E | 같은 보고서의 Athena 집계 2,000건 기준 | E2E p95 약 1,331,884ms(22.2분), 분석 이벤트 2,000건 | HTTP 238,637건과 집계 단위가 다르며 request 단위 계보·중복 제거 조건은 입증되지 않음 |
| G2 | Worker Auto Scaling, 최대 10 tasks 관찰 | 전체 구간 E2E p95 1,666,924ms, 시간 구간별 p95는 backlog 구간 약 1,724,230ms에서 회복 후 약 177ms | 177ms는 전체 실행 p95가 아니라 backlog 해소 뒤의 시간 구간 값 |
| G3-A | Ingest 1개 고정 상태의 목표 RATE300 시나리오 | 202 약 44%, 실패 약 55% | 이후 시험과 Ingest 설정이 달라 직접 비교하지 않음 |
| G3-B | Ingest min 2/max 4 Auto Scaling 변경 후 별도 RATE80/120 시나리오 | RATE80: 202 약 76%, RATE120: 202 100% | 초기 task·cooldown 등 조건이 통제되지 않았고 실제 도달률도 별도 확인이 필요하므로, 120 req/s를 최대 수용량으로 단정하지 않음 |

상세 근거는 [G0 부하테스트 보고서](docs/G0%20부하테스트%20보고서.md), [G1 부하테스트 보고서](docs/G1%20부하테스트%20보고서.md)에 있습니다. G2·G3는 발표 산출물의 시계열 그래프와 실험 조건을 함께 확인해야 합니다.

<br>

## 기술 스택

| 영역 | 기술 |
| --- | --- |
| Backend | Java 21, Spring Boot 4.0.1, Gradle multi-module, Lombok |
| Frontend | JavaScript, React 19, Vite 7, Axios, Recharts |
| Messaging | Amazon SQS Standard Queue, SQS DLQ, EventBridge |
| Data | DynamoDB, S3, Athena |
| Data delivery | Kinesis Data Firehose |
| Infrastructure | ALB, ECS Fargate, ECR, CloudWatch (AWS 배포 기록 기준; task definition은 저장소에 없음) |
| CI/CD | GitHub Actions, GitHub OIDC → AWS IAM Role (과거 배포 구성) |
| Test / Load | JUnit 5, AssertJ, k6 |

<br>

## 모듈 구성

```text
.
├── common       # 메시지 계약, enum, 공통 DTO
├── ingest-api   # 요청 수용과 SQS enqueue
├── worker       # SQS 소비, 상태 전이, 정원 차감, DLQ·분석 이벤트
├── admin-api    # 이벤트·추첨 운영 API
├── frontend     # React 사용자·관리자 화면
├── k6           # G0~G3 부하 테스트 스크립트
└── docs         # 설계, 데이터 흐름, 부하 테스트 보고서
```

<br>

## 빌드와 테스트

요구 사항: JDK 21

```bash
java -version  # 21 확인
./gradlew clean build
```

프론트엔드:

```bash
cd frontend
npm ci
npm run dev
```
