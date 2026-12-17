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

**[B 설정 지속 처리량 검증 · 30분씩 18회](docs/benchmarks/sustained-capacity.md)** · 모의 PG 연결 대기열 64에서 초당 30·35·40명과 결제 복구 동시성 4·8을 교차 측정했습니다. 30명/초·복구 8은 최종 정산 3/3회, 전체 기준 2/3회로 가장 유리했습니다. 세 번 모두 전체 기준을 만족한 조합이 없어 안정적인 최대 처리량은 확정하지 않았습니다.

**[PG 지연과 복구 동시성 · 45회 + 연결 대기열 대조 6회](docs/benchmarks/pg-grid.md)** · 정산 성공은 동시성 4·8·12에서 각각 13·14·0회였습니다. 50ms·동시성 12에서 모의 PG 연결 대기열을 5에서 64로 바꾸자 연결 시간 초과가 579건에서 0건으로 줄고 정산이 3회 모두 성공했습니다. 구매 p95는 목표를 넘겨 기본 설정을 유지했습니다.

**[미확정 결제 기반 백프레셔 · 30분씩 6회](docs/benchmarks/backpressure.md)** · B에서 고정·동적 입장을 비교했습니다. 424,346건 모두 정산됐지만 동적 제어에서 구매 p95 중앙값이 309 → 4,639ms로 늘고 시작 누락이 96 → 7,561건으로 증가했습니다. 고정 입장을 기본값으로 유지했습니다.

WSL 한 대에서 수행한 독립 실험입니다. 각 행의 처리 범위와 부하 조건이 다릅니다. 세부 보고서에 실패한 회차와 측정 원본을 함께 두었습니다.

**[40명/초 지속 부하 · 30분씩 6회](docs/benchmarks/endurance.md)** · 공유 풀 B와 쿠폰 전용 풀 D 모두 전체 기준은 1/3회 통과했습니다. 구매 p95 중앙값은 B 471ms, D 356ms였지만 D에서 미확정 결제 3,079건이 남은 회차가 있어 40명/초를 지속 운영 한도로 채택하지 않았습니다.

**[배치와 풀 격리 효과 분리 · 12회 교차 실험](docs/benchmarks/factorial.md)** · 공유 풀에서 배치만 적용해도 부하 종료 미발급 중앙값이 2,109 → 7건으로 줄었습니다. 배치와 전용 풀을 함께 쓴 D는 발급량 중앙값이 초당 47.34장으로 가장 높았습니다. 75,169건이 최종 정산됐지만 100명/초에서 구매 지연과 도착 누락 기준을 만족한 조합은 없었습니다.

**[Kafka 쿠폰 발급과 DB 풀 격리](docs/benchmarks/coupon.md)** · 총 8개 연결을 유지하면서 최대 32건씩 소비했습니다. 3쌍 모두 발급량이 증가했고 중앙값은 초당 21.23 → 32.70장이었습니다. 구매 p95 중앙값은 5.33 → 6.09초로 늘었습니다.

**[미확정 결제 복구 검증](docs/benchmarks/recovery.md)** · 과부하 종료 후 30초간 확정한 결제의 중앙값이 300건에서 1,113건으로 늘었습니다. 최종 정산은 기존 0/3회, 개선 3/3회 통과했지만 구매 지연과 도착 누락은 남았습니다.

**[최신 처리량 보고서](docs/benchmarks/capacity.md)** · 90초씩 16회 측정했습니다. 기본 설정에서 초당 40명은 2회 모두 통과했고, 45명은 1회, 50명은 0회 통과했습니다. 대조군에서 승인이 초당 69.49건일 때 쿠폰 발급은 초당 24.05장에 그쳤습니다.

| 단계·문제 | 가설 | 검증 | 결과와 실패 | 한계와 트레이드오프 |
|---|---|---|---|---|
| [재고 경합](docs/step2-run.md) · 초과 판매 | 재고 선점과 DB 검증을 조합하면 경합을 줄인다 | 80명·재고 20개, 4개 전략 | 낙관적 락은 재시도 소진·시간 초과 후 쿼리 단순화. 최종 모두 20건 확정 | 1회 고정 순서. Lua는 장애 복구가 추가로 필요 |
| [선점 복구](docs/stock-recovery.md) · Redis와 DB 차이 | DB 이력으로 복구할 수 있다 | JVM 강제 종료, Redis 유실 | 각각 16.21초, 1.85초 뒤 복구 확인 | 거래별 이력 쓰기와 주기적 조회 비용 |
| [결제 경계](docs/domain-boundaries.md) · 중복 결제 | 요청 키와 DB 조건부 갱신으로 재실행을 제한한다 | 동시 재요청·잘못된 요청·중복 발급 검사 | 충돌 요청 거부와 재처리 후 단일 발급 확인 | PG의 키 보존·조회 계약 필요 |
| [스파이크](docs/benchmarks/step4.md) · 도착 누락 | 입장 대기가 VU를 점유한다 | 14초, 240 VU, 입장 50·80명/초 | 초기 40/618회 누락. 재측정 입장 p95 2,659.3 → 4ms | 버킷 크기도 바뀌고 주문 p95 편차 증가 |
| [등록·예약 목표](docs/benchmarks/step4.md) · 짧은 요청과 예약 혼동 | 입장량을 높이면 목표에 도달한다 | 등록 5천 RPS·예약 500 TPS 분리 | 초기 2,620 RPS·92.16 TPS 미달. 입장 800에서 등록 2/3회 통과, 예약 1천 명은 0/3회 | 짧은 버스트와 워밍업 영향 |
| [품절과 PG 중단](docs/benchmarks/step4.md) · 슬롯과 재고 잔류 | 품절 시 입장권을 해제하고 미확정은 복구한다 | 200명·재고 40개 및 별도 PG 중단 60건 | 초기 슬롯 잔류 수정 후 40건 승인·160건 품절. PG 장애 60건은 해제 후 8.089초에 수렴 | 품절과 결제 보류를 구분해야 함 |
| [예약 동시성](docs/benchmarks/step4.md) · 단일 행 경합 | 동시 요청을 줄이면 지연이 짧아진다 | 40·12 VU 각 3회 | 500 TPS 통과 2/3 → 3/3, 주문 p95 93.10 → 26.21ms | 예약 TPS 중앙값 581.76 → 535.07, 결제 제외 |
| [PG 슬롯](docs/benchmarks/step4.md) · 승인 보류 | 짧은 대기가 이관을 줄인다 | 0·25ms 각 480건 | 이관 27 → 18건, 결제 p95 103.02 → 129.25ms | MVC 스레드 점유로 기본 대기 0ms 유지 |
| [Outbox](docs/benchmarks/relay.md) · 발행 적체 | 선점 후 배치 전송이 ACK 대기를 줄인다 | 사전 승인 1,200건, 소비자 1개, 각 3회 | 단건 109.36 → 배치 1,911.26건/초 | 중복 전송 방어 필요. 쿠폰 완료는 4.265초 |
| [트래픽 격리](docs/benchmarks/isolation.md) · 일반 주문 지연 | 전용 연결과 스레드가 전파를 막는다 | 타임딜 재고 잠금, JVM 공유·분리 | 일반 구매 p95 3,962.5 → 64.5ms. 타임딜 15건은 503 | 여유 자원 공유가 어려워짐 |
| [입장 정책](docs/benchmarks/admission.md) · 주문 503 | 동적 제한이 고정보다 유리하다 | 40명씩 3회, 활성권 상한 8개 | 양쪽 120건 성공. 동적 p95 8.460초로 고정 5.471초보다 느림 | 고정 제한은 상황 변화에 자동 대응하지 못함 |
| [장애 주입](docs/benchmarks/chaos.md) · 승인 후 503 | 기존 거래를 조회하면 중복 승인을 피한다 | Redis·Kafka·MySQL·PG 장애 6종 | 승인 직후 DB 단절, 복구 후 2.276초에 정산. 승인 POST 1회 | 미확정 동안 재고 보류. 단절 시간 제외 |
| [지속 부하](docs/benchmarks/soak.md) · 후반 지연 | 결제 확정 전 구간이 느려졌다 | 8명/초, 15분, DB 시각 대조 | 구매 p95 100 → 202ms. 2건 시간 초과 후 조회 복구 | 최초 기록에는 PG 내부 계측 없음 |
| [원장 교차 검증](docs/benchmarks/cross/README.md) · 원장 쓰기 비용 | 연결 재사용과 WAL로 줄인다 | [원장 단독](docs/benchmarks/latency.md) 및 15분씩 3쌍 | 세 쌍 모두 구매 p95 감소. 중앙값 96 → 64ms | 원장 접근 직렬화, 로컬 모의 PG 한정 |
| [처리량 경계](docs/benchmarks/capacity.md) · 8명/초 이상 검증 | 기본 한도 50명까지 지연 목표를 지킨다 | 8~60명/초, 35~50명 구간 반복 | 40명 2/2회, 45명 1/2회, 50명 0/2회 통과 | 90초 결과로 장기 안정성을 보장할 수 없음 |
| [입장·소비 병목](docs/benchmarks/capacity.md) · 입장 대기 | 한도를 높이면 발급까지 빨라진다 | 한도 50 → 120, 유입 최대 100명/초 | 60명에서 입장 p95 2,609 → 167ms. 100명에서 미발급 최대 3,597건 | DB 연결 대기와 소비 적체 동반 |
| [과부하 실패](docs/benchmarks/capacity.md) · k6 도착 누락 | VU를 늘리면 승인량이 증가한다 | 100명/초, 128 → 256 VU | 승인 69.49 → 50.46건/초. 정산 시점 937건 미확정 | 동시성 확대가 복구 부담을 키움. 최종 복구 여부 미확인 |
| [미확정 결제 복구](docs/benchmarks/recovery.md) · 937건 잔류 | 선점 커밋과 PG 왕복 비용을 줄인다 | 최대 4건 병렬 처리, 100명/초·256 VU 교차 3쌍 | 최종 미확정 중앙값 1,215 → 0건. 개선 18,583건 정산 | 30초 미발급 중앙값 4 → 489건, DB·PG 경합 가능 |
| [쿠폰 소비](docs/benchmarks/coupon.md) · 발급 적체 | 전용 연결과 배치 커밋으로 적체를 줄인다 | 공유 8개와 주문·결제 7개 + 쿠폰 1개를 3쌍 비교 | 종료 시 미발급 중앙값 1,903 → 6건. 6회 모두 최종 정산 통과 | 구매 p95 두 쌍 악화, 전체 부하 기준 0/6회 통과 |
| [2×2 교차 검증](docs/benchmarks/factorial.md) · 두 변경의 효과가 겹치는가 | 배치와 풀 격리로 경합을 각각 줄인다 | 단건·배치 × 공유·격리, 각 3회 | 배치 적용에 따른 발급량 차이 중앙값은 공유 풀 +20.35장/초, 전용 풀 +1.28장/초 | 전용 연결의 추가 효과는 승인 공급량에 따라 달라졌다 |
| [장시간 안정성](docs/benchmarks/endurance.md) · 단기 통과가 지속되는가 | 전용 풀이 결제와 발급의 경합을 줄인다 | B·D 교차 3쌍, 총 180분 | 정산 B 3/3회, D 2/3회. 시작 누락은 각각 826·534건 | 미확정 누적과 호스트 부하 편차를 함께 봐야 한다 |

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
<summary>전체 테스트 재현 · Java 40건, Python 33건</summary>

2026-12-16 Java 단위 7건, 통합 33건과 Python 33건이 모두 통과했습니다. [회귀 검증과 과부하 정산 실패](docs/benchmarks/capacity.md)를 구분해 기록했습니다.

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
