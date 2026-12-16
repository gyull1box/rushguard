# Step 3 · 결제 승인과 이벤트 복구

## 실행

저장소 루트에서 실행한다. Java 21과 Compose v2가 필요하다. [002 재고 복구 스키마](stock-recovery.md)와 [003 판매 유형](traffic-isolation.md)을 적용한다. payment 프로필을 지정하지 않으면 기존 예약 실험만 실행된다.

```bash
docker compose --profile payment up -d
docker compose ps -a
docker compose logs topics
curl -fsS http://127.0.0.1:8091/health
docker compose exec -T mysql sh -c 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -utimedeal timedeal' < ops/create-deal.sql
./mvnw spring-boot:run -Dspring-boot.run.profiles=payment
```

MySQL, Redis, Kafka, pg-simulator의 healthy와 topics의 Exited (0)을 확인한다. PG를 호스트에서 별도로 실행할 때는 Compose에서 payment 프로필을 빼고 `python3 pg-simulator/server.py`를 실행한다. 두 실행 방식은 서로 다른 SQLite 원장을 사용하므로 실험 중 바꾸지 않는다. 실거래나 개인정보를 입력하지 않는다. 주문 API의 구매자 헤더와 PG 모드 제어는 로컬 테스트 전용이다.

## 결제 재현

새 터미널에서 [Step 2](step2.md)의 대기열 및 주문 API로 예약한다. 아래 예시에서 order는 응답의 orderId, 금액은 priceKrw, buyer는 예약 구매자와 일치해야 한다. 다른 주문에는 새 결제 키를 사용한다.

```bash
order=1
buyer=501
key="local-order-$order"
pay() {
  curl -i -X POST "http://127.0.0.1:8080/orders/$order/payments" \
    -H "X-Buyer-Id: $buyer" -H "Idempotency-Key: $key" \
    -H 'Content-Type: application/json' -d '{"amountKrw":10000}'
}
pay
pay
```

| 응답 | 의미 | 다음 동작 |
|---|---|---|
| 200 APPROVED | 승인과 Outbox 저장 완료 | 쿠폰은 비동기 발급 |
| 200 DECLINED | PG 확정 거절, 주문 취소와 재고 반환 | 같은 키로 같은 결과 조회 |
| 202 PENDING | 처리 중이거나 서킷·동시 호출 한도로 전송 보류 | 동일 요청으로 상태 조회 |
| 202 UNKNOWN | 전송 결과 불명 | PG 조회 후 확정될 때까지 재고 유지 |
| 400 / 404 | 키 형식 또는 금액 오류 / 구매자 소유 주문 없음 | 요청 확인 |
| 409 | 가격 불일치, 키 충돌, 만료 또는 상태 충돌 | 원래 주문과 키 확인 |

키는 공백 없는 출력 가능 ASCII 1~128자다. 같은 주문과 구매자, 금액의 SHA-256과 결제 키를 비교한다. PG는 주문에 영속화된 admission_id를 가맹점 거래 키로 사용한다. 주문 ID를 재사용해도 기존 PG 거래와 섞이지 않는다.

## PG 장애 실험

각 모드는 새 주문으로 시험한다. 모드는 해당 시뮬레이터 전체에 적용된다. 제어 요청을 보낸 뒤 위의 pay 함수를 호출한다.

```bash
curl -X PUT http://127.0.0.1:8091/mode/lost
pay
curl -X PUT http://127.0.0.1:8091/mode/normal
sleep 8
pay
```

| 모드 | PG 동작 |
|---|---|
| normal | 승인 후 참조 번호 반환 |
| decline | 확정 거절 저장 |
| slow | 승인 저장 후 응답을 3초 지연 |
| lost | 승인 저장 후 응답 없이 연결 종료 |
| down | 조회와 승인 모두 HTTP 503 |

거절은 정상적인 비즈니스 결과로 처리한다. Resilience4j는 최근 10건에서 최소 5건, 실패율 50% 이상이면 서킷을 연다. 5초 후 다음 요청부터 반열림 상태에서 2건을 시험한다. Bulkhead는 동시 8건, 대기 0초다. HTTP 기본 제한 시간은 요청당 800ms다. 조회 후 재승인은 별도로 제한 시간을 사용한다. PG에 도달하지 못한 결제도 PENDING으로 접수되므로 장애 복구 후 실제 승인이 진행될 수 있다.

## 트랜잭션과 재처리

기존 쇼핑몰에서 호출할 때는 [Step 4-3의 트랜잭션 경계](domain-boundaries.md)를 확인한다. 결제 진입점은 상위 트랜잭션 안에서 호출할 수 없다.

1. TX2에서 주문 행을 잠그고 구매자, 가격, 만료를 확인한다. PAYING 전이와 PENDING 결제 생성을 함께 커밋한다. 유일 키 충돌은 주문 변경까지 롤백한다.
2. 트랜잭션 종료 후 PG를 호출한다. 5초 이상 남은 PENDING·UNKNOWN은 1초 간격 워커가 updated_at을 갱신해 선점하고 조회한다. PG가 명시적으로 404를 보낼 때만 동일 거래 키로 재전송한다. 조회 불능에는 재고를 반환하지 않는다.
3. TX3은 PAYING인 경우만 최종 전이를 허용한다. 승인 시 PAID, APPROVED, 승인 이벤트를 한 번에 저장한다. 거절 시 CANCELLED와 재고 복구를 함께 커밋한다. 만료 워커는 RESERVED만 EXPIRED로 전환한다. 커밋 후 Redis 반영이 누락되면 [재고 복구 워커](stock-recovery.md)가 자동으로 보정한다.
4. Relay는 [Step 4-1의 배치 방식](benchmarks/relay.md)으로 SKIP LOCKED를 사용해 기본 32건을 선점한다. 15초 임대가 만료되면 같은 event_id로 재발행할 수 있다. Kafka 발행 대기 중에는 DB 행 락을 잡지 않는다. 각 ACK를 확인하고 해당 이벤트의 임대 토큰이 일치할 때만 PUBLISHED를 쓴다.
5. [쿠폰 소비자](benchmarks/coupon.md)는 전용 연결 1개로 최대 32건을 묶어 처리하고 배치 실패 시 개별 커밋으로 실패 위치를 찾는다. 소비자는 결제와 주문, 금액을 검증한다. TX4에서 소비 이력과 쿠폰을 함께 커밋한 뒤 오프셋을 확정한다. 중복 이벤트는 소비 이력으로 걸러내며 다른 이벤트 ID에 대해서도 주문별 쿠폰 유일 키가 적용된다. 일반 처리 실패는 250ms 간격으로 2회 재시도한 뒤 같은 파티션의 DLQ로 보낸다. DLQ 발행 실패 시 예외를 전파한다.

## 운영 확인

```sql
SELECT o.id,o.status,p.status AS payment,p.amount_krw,p.pg_reference,
       BIN_TO_UUID(e.event_id) AS event_id,e.status AS delivery,e.attempts,c.id AS coupon
FROM orders o LEFT JOIN payments p ON p.order_id=o.id
LEFT JOIN outbox_events e ON e.payment_id=p.id
LEFT JOIN coupons c ON c.order_id=o.id
ORDER BY o.id DESC LIMIT 20;
```

발행 실패 5회 이후의 FAILED는 MySQL에 남는다. 브로커 복구와 원인 확인 후 해당 이벤트만 아래처럼 되돌린다. 원본 ID를 보존한다.

```sql
UPDATE outbox_events SET status='READY', attempts=0, available_at=UTC_TIMESTAMP(6)
WHERE event_id=UUID_TO_BIN('확인한-이벤트-UUID') AND status='FAILED';
```

소비 실패는 별도 토픽에서 확인한다. 유효한 원본 이벤트의 일시적 처리 실패라면 원인을 해소한 후 해당 이벤트의 원본 orderId 키와 payload를 승인 토픽에 다시 보낸다. 파싱 실패한 메시지를 일괄 재투입하지 않는다.

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 --topic payment.approved.v1.dlq \
  --from-beginning --timeout-ms 5000 --property print.key=true
curl -s http://127.0.0.1:8080/actuator/prometheus | grep '^pg_'
```

프로파일의 환경 변수는 PG_URL, KAFKA_BOOTSTRAP_SERVERS, MYSQL_PORT, REDIS_PORT다. OUTBOX_BATCH_SIZE는 선점 건수와 한 배치의 동시 발행 수를 제한한다. COUPON_CONCURRENCY는 인스턴스당 쿠폰 소비자 수다. 영구적인 PG 조회 불능은 운영자 확인 대상으로 남는다.

## 통합 테스트

2026-12-15 WSL2에서 Java 21, MySQL 8.0.44, Redis 7.2.17, Kafka 3.9.1 KRaft로 검증했다. 예약 11건과 결제 7건이 통과했다. 실패·오류·건너뜀은 모두 0건이었다. Compose는 설정만 검증했다.

| 장애 또는 경합 | 실제 검증 |
|---|---|
| 동일 결제 16회 동시 요청 | PG 승인 요청 1회, 결제·Outbox·쿠폰 각각 1건. 임대 만료 후 재발행도 확인 |
| 응답 유실과 지연 | UNKNOWN 상태에서 재고 유지, PG 조회로 두 주문 승인 확인 |
| PG 장애 | 503 응답 5회 후 OPEN, 6번째는 미전송. HALF_OPEN을 수동 전환하고 6건 복구 |
| 거절과 예약 만료 | 중복 처리 후에도 DB와 Redis 양쪽 잔량 20개 |
| PG 승인 후 TX3 직전 중단 상태 | 저장된 PENDING과 PG 원장으로 기존 거래 참조 번호 복원 |
| 발행 ACK 실패 주입 | 5회 실패 후 동일 이벤트 ID로 FAILED 유지, 주문은 PAID |
| 잘못된 Kafka 메시지 | DLQ에서 원본 메시지 확인 |

기존 데이터와 분리된 빈 MySQL 스키마와 Redis를 사용한다. 테스트는 전체 주문 테이블이 비었는지 검사하고 테스트 딜을 생성한다. 실행 중에는 같은 DB에서 별도 앱을 실행하지 않는다. 테스트가 KRaft 브로커와 Python PG 프로세스를 자동으로 시작한다. 필요하면 `-Dpython=python`으로 실행 파일명을 지정한다.

```bash
./mvnw test -DPAYMENT_IT=true -Dtest=PaymentFlowTest
TIMED_TEST=true TWO_NODES=true ./mvnw package -DPAYMENT_IT=true
```

[통합 테스트](../app/src/test/java/io/timedeal/payment/PaymentFlowTest.java)는 스케줄링을 끄고 워커를 직접 실행한다. 장애 경계를 재현하기 위해 일부 테스트에서 DB 시각과 발행 상태를 조정한다. 이는 서버 강제 종료, 장시간 부하, 다중 브로커 장애 시험과 구분한다.
