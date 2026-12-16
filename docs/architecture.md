# 타임딜 주문·결제 엔진 설계

현재 구현의 경계와 제약을 설명한다. [설계 결정 기록](adr/README.md)에서 대안과 재검토 조건을 확인할 수 있다. 입장 제어와 재고 전략은 [Step 2 가이드](step2.md), 결제·만료·이벤트 복구는 [Step 3 가이드](step3.md)를 참고한다.

## 1. 전체 흐름

```text
 k6 / Client                     Java 21 · Spring Boot 3.x
      │                          ┌────────────────────────────────────┐
      ├─ 대기 등록 / 순번 조회 ──►│ Queue API ──► Redis ZSET + Lua     │
      │                          │ 입장 제어 ◄── 순번 / 예산 / TTL    │
      ├─ 입장권으로 주문 ───────►│ Order API ──► StockStrategy        │
      │                          │                │       ↕ Redis     │
      │                          │                └──► MySQL TX1      │
      └─ 결제 키로 승인 요청 ───►│ Payment API ──────► MySQL TX2      │
                                 │   ├─ timeout / bulkhead / breaker ├─► Mock PG
                                 │   └─ 승인 결과 ──► MySQL TX3      │
                                 └────────────────────────────────────┘
 MySQL outbox ──► Relay ──► Kafka payment.approved.v1 (key = orderId)
                              ├─► Coupon Consumer ──► MySQL TX4
                              └─► 재시도 소진 ──► payment.approved.v1.dlq
 복구 워커 ──► 만료 예약 반환 / PG 결과 재조회 / Outbox 임대 만료 회수
 Grafana ──► Prometheus ◄── Actuator (pull) / k6 (remote write)
```

[트래픽 격리](traffic-isolation.md) 구성은 같은 JAR을 flash와 regular 두 JVM으로 실행한다. 일반 판매는 대기열을 거치지 않으며 별도 입장권 UUID로 예약한다. 위 다이어그램의 TX1부터 같은 주문·결제 모델을 사용한다. 공통 워커와 쿠폰 소비자는 flash에서 실행한다. shared는 같은 풀에서 두 주문 경로를 비교하는 프로필이다. [쿠폰 소비](benchmarks/coupon.md)는 전용 Hikari 연결 1개를 쓴다. payment,flash에서는 주문·결제·워커 7개와 쿠폰 1개로 총 8개다.

### 경계와 가정

- 하나의 딜은 단일 가격의 쿠폰 상품이다. 구매자당 주문은 취소·만료 포함 1회, 주문당 1개, 결제 1건이다. 통신 재시도는 기존 주문을 조회한다. 환불·부분 승인·재구매는 제외한다. 구매자 ID는 인증된 주체 기준이며 실험에서는 가상 ID를 쓴다.
- 선착순 기준은 Redis가 등록을 처리한 순서다. 입장 기회를 FIFO로 제공한다. 동시 입장 구간에서는 먼저 예약을 커밋한 사람이 재고를 확보한다. 엄격하게 앞 순번에 재고를 배정해야 한다면 발급 전에 순번대로 재고를 예약해야 하며 미응답자에 의한 재고 점유 비용이 생긴다.
- Spring MVC와 블로킹 JPA·JDBC를 사용한다. QueryDSL은 빌드에만 등록했다. WebFlux와 가상 스레드 비교는 미실시다.
- WaitingQueue는 Lua 스크립트를 호출하고 StockEngine은 재고 전략을 선택한다. 결제 요청과 승인 판정은 순수 Java 도메인에 두고 PG 호출과 DB 변경은 각각 PaymentGateway와 PaymentTransactions가 담당한다.

## 2. 핵심 ERD

```mermaid
erDiagram
    DEALS ||--|| INVENTORY : owns
    DEALS ||--o| REGULAR_SALES : classifies
    INVENTORY ||--o{ ORDERS : reserves
    INVENTORY ||--o| STOCK_RECOVERY : schedules
    ORDERS ||--o{ STOCK_MOVEMENTS : records
    REGULAR_SALES {
        bigint deal_id PK,FK
    }
    STOCK_MOVEMENTS {
        bigint deal_id PK
        bigint inventory_version PK
        bigint order_id FK
        string reason
        smallint delta
        int available_after
    }
    STOCK_RECOVERY {
        bigint deal_id PK,FK
        datetime next_run_at
        binary lease_token
        int failures
        datetime last_success_at
    }
    ORDERS ||--o| PAYMENTS : pays
    PAYMENTS ||--o{ OUTBOX_EVENTS : emits
    ORDERS ||--o| COUPONS : grants
    OUTBOX_EVENTS ||..o{ PROCESSED_EVENTS : deduplicates
    DEALS {
        bigint id PK
        bigint price_krw
        datetime starts_at
        datetime ends_at
    }
    INVENTORY {
        bigint deal_id PK,FK
        int initial_qty
        int available_qty
        bigint version
    }
    ORDERS {
        bigint id PK
        bigint deal_id FK
        bigint buyer_id
        binary admission_id UK
        bigint price_krw
        string status
        datetime expires_at
    }
    PAYMENTS {
        bigint id PK
        bigint order_id FK,UK
        binary idempotency_key UK
        binary request_hash
        binary pg_reference UK
        bigint amount_krw
        string status
    }
    OUTBOX_EVENTS {
        binary event_id PK
        bigint payment_id FK
        string event_type
        json payload
        string status
        datetime available_at
        binary lease_token
    }
    PROCESSED_EVENTS {
        string consumer_name PK
        binary event_id PK
    }
    COUPONS {
        bigint id PK
        bigint order_id FK,UK
        binary code UK
    }
```

실제 제약은 [주문·결제](../infra/mysql/001-schema.sql), [재고 변경과 복구](../infra/mysql/002-stock-recovery.sql), [일반 판매](../infra/mysql/003-regular.sql) SQL에 있다. 딜과 재고는 함께 생성한다. orders의 (deal_id, buyer_id), outbox_events의 (payment_id, event_type)는 각각 복합 유일 키다. 소비 이력과 Outbox는 event_id로 논리적으로 연결한다. 소비자는 발행 테이블의 보관 주기에 의존하지 않는다. 시간은 UTC, 원화는 정수로 저장한다.

## 3. 입장 제어와 재고 전략

1. 딜별 키에 동일한 해시 태그를 사용한다. 등록 Lua에서 기존 회원 순번을 먼저 조회한 뒤 신규 등록만 INCR와 ZADD로 처리한다. ZSET score는 딜별 증가 순번이며 member는 구매자 ID다. 재접속해도 순번이 밀리지 않는다.
2. 조회 과다는 사용자별 토큰 버킷과 재조회 지연으로 제한한다. 별도의 딜별 발급 예산과 활성 입장권 상한을 적용한다. Lua 한 번에 소량만 선두에서 꺼내 구매자·딜에 묶인 임의 입장권을 TTL과 함께 기록한다. 응답 유실 시 같은 입장권을 조회한다.
3. 주문 재시도는 기존 주문을 먼저 확인한다. 신규 주문만 입장권과 판매 시간을 검증한다. MySQL 유일 키로 중복 사용을 막는다. Redis 장애 시 신규 입장을 중지하고 기존 결제·복구는 계속한다. AOF everysec로 유실된 대기 순번은 DB에서 복원할 수 없다. 재시작 시 발급을 정지하고 대기열 손실 여부와 미처리 예약을 확인한다.

| 실험군 | TX1 전후의 차이 | 주된 관측값 |
|---|---|---|
| 비관적 락 | PK로 FOR UPDATE 후 검사·차감 | 행 락 대기, 커넥션 점유 |
| 낙관적 락 | version 일치 시 갱신, 충돌 시 새 트랜잭션에서 제한된 재시도 | 충돌률, 재시도당 비용 |
| Redisson | 딜 락 획득 후 TX1, 커밋 후 해제. 소유권 유실에 대비해 DB 조건부 차감 유지 | 락 획득 시간, 타임아웃 |
| Redis Lua | 요청별 임시 선점 후 TX1에서 조건부 차감. 실패 확정 시 한 번만 반환 | Redis 지연, 미확정 선점, 보정 지연 |

모든 경로의 성공 기준은 MySQL 재고 차감과 주문 생성의 동시 커밋이다. 재고는 0 미만으로 내리지 않고 모든 갱신에서 version을 증가시킨다. Lua 경로도 최종 DB 쓰기 경합은 남는다. DB 결과가 불명확하면 선점을 즉시 풀지 않는다. [복구 워커](stock-recovery.md)가 MySQL 버전과 잔량을 기준으로 Redis에서 미만료 선점 수를 빼고 보정한다. 유실된 대기 순번은 복구 대상에서 제외한다.

직접 예약 실험과 대기열 포함 실험을 분리한다. 같은 딜 재고·도착률·DB 풀·인스턴스 수로 비교하며 분산 락 실험에는 앱 2개 이상을 사용한다. 품절 응답을 성공 주문 TPS에 넣지 않는다. 초기 경쟁 구간과 매진 이후 구간을 분리해 p95/p99, 성공 커밋 수, 기술 오류율을 기록한다.

## 4. 트랜잭션과 복구

| 경계 | 원자적으로 처리할 변경 | 실패 처리 |
|---|---|---|
| TX1 예약 | 재고 1개 차감 + RESERVED 주문과 가격 스냅샷 + 재고 변경 이력 | 삽입 충돌 시 전체 롤백 |
| TX2 결제 시작 | 미만료 RESERVED → PAYING + PENDING 결제 저장 | 같은 키와 동일 요청이면 기존 상태 반환, 다른 내용이면 409 |
| 트랜잭션 외부 | 고정된 가맹점 결제 키로 PG 요청 | 시간 초과 시 UNKNOWN으로 남기고 PG 조회 |
| TX3 승인 | 결제 APPROVED + 주문 PAID + 승인 Outbox 저장 | PG 승인 후 DB 실패 시 PENDING 또는 UNKNOWN을 재조회해 같은 전이 수행 |
| TX4 발급 | 최대 32건의 소비 이력과 쿠폰을 함께 저장 | 커밋 후 오프셋 확정, 재전달은 소비 이력으로 판별 |

- 결제 요청은 소유자 확인 후 주문 ID·구매자·서버 확정 금액으로 정규화하여 해시한다. 동일 주문에 다른 결제 키를 허용하지 않는다. PG가 키 기반 중복 방지와 거래 조회를 지원한다는 가정이 필요하다.
- 만료 워커는 RESERVED → EXPIRED에 성공한 경우만 같은 트랜잭션에서 재고를 복구한다. PG의 확정 거절은 PAYING → CANCELLED와 DECLINED, 재고 복구를 함께 커밋한다. PAYING은 TTL로 반환하지 않는다. 조회 불능이 지속되면 운영 확인 대상으로 남긴다.
- PG 호출은 DB 연결을 반환한 뒤 실행한다. 연결·읽기 제한 시간, 동시 호출 상한, Resilience4j 서킷 브레이커를 함께 적용한다. 전송 전 차단이 확실한 요청은 미전송으로 처리하고, 전송 여부가 불확실한 요청은 결과 조회 후에만 재시도한다.
- Relay는 SKIP LOCKED로 짧게 선점해 SENDING과 임대 만료 시각을 저장한다. Kafka ACK 후 동일 lease_token으로 PUBLISHED 처리한다. 임대 만료 시 회수한다. ACK 직후 중단되면 중복 발행될 수 있어 event_id를 유지한다. 발행 재시도 소진 건은 DB의 FAILED에서 복구한다.
- 소비 실패는 제한된 재시도 후 DLQ 기록을 확인하고 오프셋을 확정한다. 재처리 시 원본 event_id를 유지한다. 효과 중복은 소비 이력과 쿠폰의 주문 유일 키로 막는다.

## 5. 정산 기준

진행 중에는 딜별로 초기 재고 − 가용 재고 = RESERVED + PAYING + PAID 주문 수다. 정산기는 미확정 주문과 발급 누락을 대조한다. DLQ는 별도로 [운영 절차](step3.md)에 따라 확인한다. 제한 시간 내 수렴하지 않으면 정산 미완료로 보고한다.

- 수렴 후 초기 재고 − 가용 재고 = PAID 주문 수 = APPROVED 결제 건수 = 발급 쿠폰 수
- 승인 금액 합계 = PAID 주문의 가격 스냅샷 합계. 고정 단가라면 단가 × 차감 수량과도 일치해야 한다.
- 합계가 같아도 주문별 누락이 상쇄될 수 있다. 주문 ID별 승인·쿠폰 존재 여부, 금액 차이, PG 거래 내역까지 대조한다. 각 집계는 같은 DB 스냅샷에서 읽는다.
