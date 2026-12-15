# RushGuard

**선착순 타임딜에서 재고를 초과 판매하지 않고, 결제 응답이 유실돼도 승인 내역과 쿠폰 발급을 맞추는 주문·결제 엔진입니다.** 단일 가격 쿠폰을 구매자당 한 장씩 판매하는 상황을 로컬에서 재현합니다.

[프로젝트 요약](docs/portfolio.md) · [설계와 ERD](docs/architecture.md) · [설계 결정 기록](docs/adr/README.md) · [장애 분석](docs/troubleshooting.md) · [실험 결과](#실험-결과) · [실행하기](#실행하기)

## 결제 요청이 503으로 끝났다면

PG가 승인한 직후 MySQL 연결을 끊었습니다. 고객은 503을 받았고, DB에는 주문이 `PAYING`, 결제가 `PENDING`으로 남았습니다. 복구 워커가 같은 거래번호로 승인 내역을 조회해 **연결 복구 후 2.276초**에 정산을 마쳤습니다. 이 거래의 승인 요청은 한 번이었습니다. [주입 절차](docs/chaos.md) · [관측값](docs/benchmarks/chaos.md)

```mermaid
flowchart TD
    A["타임딜 구매자"] --> B["Redis ZSET · Lua 입장 제어"]
    B --> C["TX1 · 재고 차감 + 주문 예약 + 변경 이력"]
    C --> D["TX2 · 결제 키와 PENDING 저장"]
    D --> E["DB 트랜잭션 밖에서 PG 호출"]
    E -->|승인| F["TX3 · 주문 PAID + 결제 APPROVED + Outbox"]
    E -->|응답 유실| G["복구 워커 · 기존 거래 조회"]
    G -->|승인 확인| F
    E -->|확정 거절| H["주문 취소 + 재고 반환"]
    G -->|거절 확인| H
    F --> I["Outbox Relay → Kafka"]
    I --> J["TX4 · 소비 이력 + 쿠폰 발급"]
    I -->|소비 재시도 소진| K["DLQ"]
```

- **선착순의 범위**는 Redis가 요청을 등록한 순서에 따른 입장 기회입니다. 동시에 입장한 구매자 중 MySQL 예약을 먼저 커밋한 사람이 재고를 확보합니다.
- **결제 중복 방지**는 요청 키와 본문 검증, PG 거래 키, DB 유일 제약을 함께 사용합니다. 확정되지 않은 결제의 재고는 시간이 지났다는 이유로 반환하지 않습니다.
- **이벤트 재전달**을 허용합니다. 소비 이력과 주문별 쿠폰 유일 키로 동일 주문에 쿠폰이 두 번 발급되는 것을 막습니다.

## 실험 결과

WSL 한 대에서 수행한 독립 실험입니다. 각 행의 처리 범위와 부하 조건이 다릅니다. 세부 보고서에 실패한 회차와 측정 원본을 함께 두었습니다.

| 검증 질문 | 조건과 관측 결과 | 근거 |
| --- | --- | --- |
| 동시 요청을 늘리면 예약이 빨라질까? | 재고 1,500개, 조건별 3회. 40 → 12 VU에서 예약 TPS 중앙값은 581.76 → 535.07, 주문 p95 중앙값은 93.10 → 26.21ms. 결제 제외 | [예약 교차 실험](docs/benchmarks/step4.md) |
| 승인 이벤트 1,200건을 얼마나 빨리 발행할까? | 소비자 1개 고정. 단건 → 32건 배치에서 발행량 중앙값 109.36 → 1,911.26건/초. 쿠폰 완료 중앙값은 10.973 → 4.265초 | [Outbox 병목](docs/benchmarks/relay.md) |
| 타임딜 잠금이 일반 구매까지 막을까? | 재고 행 잠금과 타임딜 40명 동시 요청. JVM 분리 후 일반 구매 p95 3,962.5 → 64.5ms. 타임딜 15건은 여전히 503 | [격리 실험](docs/benchmarks/isolation.md) |
| 동적 입장이 항상 유리할까? | 40명씩 3회. 동시 입장 8명 고정과 동적 방식 모두 120건 성공. 전체 p95 중앙값은 고정 5.471초, 동적 8.460초 | [입장 정책 비교](docs/benchmarks/admission.md) |
| 결제부터 발급까지 수량이 맞을까? | 15분, 초당 8명. 즉시 승인 7,199건과 복구 승인 2건. 주문·승인·쿠폰 각 7,201건, 승인액 72,010,000원. 구매 여정 p95는 초반 100 → 후반 202ms | [지속 부하와 정산](docs/benchmarks/soak.md) |
| 모의 PG 원장 개선 효과가 반복됐을까? | 15분씩 6회 교차 검증. 세 쌍 모두 구매 p95 감소. 실행별 p95 중앙값은 전체 96 → 64ms, 후반 101 → 51ms. 43,203건 정산 일치 | [교차 검증](docs/benchmarks/cross/README.md) · [구간 분석](docs/benchmarks/latency.md) |

## 실행하기

Linux 또는 WSL에서 JDK 21, Docker Compose v2, Python 3와 venv를 사용합니다. PG는 로컬 시뮬레이터입니다. [기존 MySQL 볼륨에는 001~003 스키마](docs/local.md)가 필요합니다. 새 볼륨은 자동으로 초기화됩니다.

**터미널 1**에서 인프라와 타임딜 서버를 실행합니다. `topics`가 종료 코드 0으로 끝나고 MySQL·Redis·Kafka·PG가 healthy인지 확인합니다.

```bash
git clone https://github.com/gyull1box/rushguard.git
cd rushguard
docker compose --profile payment up -d
docker compose ps -a
./mvnw -q -Dtest=PaymentDomainTest,AdmissionPolicyTest package
java -jar target/timedeal-0.1.0-SNAPSHOT.jar --spring.profiles.active=payment,flash --deal.strategy=LUA
```

**터미널 2**에서 저장소 루트로 이동해 같은 결제를 재요청해 봅니다. 실행할 때마다 재고 한 개짜리 새 딜이 생성됩니다.

```bash
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install -r ops/requirements.txt
python3 ops/demo.py
```

[데모](ops/demo.py)는 같은 키로 결제를 재요청하고 다른 키가 409로 거절되는지 확인합니다. 정상 결과는 `settlement.passed=true`, `approvedKrw=10000`, `coupons=1`입니다. 종료하려면 앱을 중지한 뒤 `docker compose --profile payment down`을 실행합니다. 볼륨은 유지됩니다.

<details>
<summary>전체 테스트 재현 · Java 36건, Python 14건</summary>

데모 데이터가 없는 별도 MySQL과 Redis를 사용합니다. 001~003 스키마만 적용한 빈 DB에서 실행하세요. 아래 포트는 전용 인스턴스에 맞게 변경합니다. 테스트가 별도 JVM, 로컬 PG와 내장 Kafka 브로커를 시작합니다.

```bash
source .venv/bin/activate
MYSQL_PORT=13325 REDIS_PORT=16395 TIMED_TEST=true TWO_NODES=true ./mvnw test -DPAYMENT_IT=true
python3 -m unittest discover -s ops -p 'test_*.py'
```

</details>

## 코드와 검증 경로

| 관심사 | 구현 | 재현과 판단 |
| --- | --- | --- |
| 입장과 예약 | [Redis Lua](app/src/main/resources/lua/queue.lua) · [재고 전략 4종](app/src/main/java/io/timedeal/inventory/StockEngine.java) | [예약 API](docs/step2.md) · [경합 실험](docs/step2-run.md) · [재고 복구](docs/stock-recovery.md) |
| 결제와 복구 | [도메인 규칙](app/src/main/java/io/timedeal/payment/domain) · [트랜잭션](app/src/main/java/io/timedeal/payment/PaymentTransactions.java) | [결제 API](docs/step3.md) · [거래 경계](docs/domain-boundaries.md) |
| 비동기 발급 | [발행기](app/src/main/java/io/timedeal/payment/OutboxRelay.java) · [소비자](app/src/main/java/io/timedeal/payment/CouponConsumer.java) | [주문별 정산](ops/reconciliation/check.py) · [k6와 Grafana](docs/step4.md) |
| 운영과 확장 | [트래픽 격리](docs/traffic-isolation.md) · [입장 제어](docs/admission.md) | [지속 부하](docs/soak.md) · [쇼핑몰 적용 검토](docs/production-review.md) |

**실험 환경**은 Java 21, Spring Boot 3.5.7 MVC, JPA와 JDBC, MySQL 8.0, Redis 7.2, Redisson, Kafka KRaft, Resilience4j, Prometheus, Grafana, k6입니다. QueryDSL은 의존성만 등록돼 있습니다. WebFlux 비교와 실제 PG 연동은 수행하지 않았습니다.

**운영 전제**로 인증된 구매자 식별, 행사 전용 재고, PG의 멱등키 보존과 조회 계약이 필요합니다. 실험용 사용자 헤더, 기본 비밀번호, PG 장애 제어 API는 외부에 노출하지 마세요. 단일 브로커 실험은 다중 노드 장애 내성을 검증하지 않습니다.
