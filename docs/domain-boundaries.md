# Step 4-3 · 주문과 결제의 트랜잭션 경계

기존 결제 서비스는 검증, SQL 실행, PG 통신, HTTP 오류 변환을 함께 처리했다. 내부 트랜잭션 블록이 끝나도 호출자가 시작한 트랜잭션에 참여한 경우에는 커밋되지 않는다. 이때 PG 응답을 기다리는 동안 주문 행 잠금이 유지되고, 승인 이후 상위 트랜잭션이 롤백될 수도 있다.

## 쇼핑몰 연동 시 호출 규칙

주문 예약을 먼저 커밋하고, 결제 요청은 트랜잭션이 없는 진입점에서 Spring이 관리하는 PaymentService로 보낸다. 결제 메서드를 상위 서비스의 @Transactional 블록에서 직접 호출하면 Propagation.NEVER가 PG 요청 전에 예외를 발생시킨다. 기존 연동 코드에 이 호출 패턴이 있다면 두 작업의 경계를 먼저 분리한다. 비동기 연동이 필요하면 결제 요청을 유실하지 않도록 별도 영속화가 필요하다.

```text
OrderService → StockEngine → [TX1 재고 차감 + OrderRepository.insertOpenDeal + 변경 이력]
PaymentController → PaymentService (외부 트랜잭션 금지)
                    ├─ PaymentTransactions.begin   [TX2 주문 잠금 + PAYING + PENDING]
                    ├─ PaymentGateway.charge       [DB 트랜잭션 없음]
                    └─ PaymentTransactions.finish  [TX3 결제 확정 + Outbox 또는 재고 반환]
```

- TX1은 [StockEngine](../app/src/main/java/io/timedeal/inventory/StockEngine.java)이 소유한다. 낙관적 락 충돌 시 매번 새 트랜잭션으로 재시도한다. OrderRepository의 MANDATORY는 트랜잭션 존재만 확인한다. 재고 차감과 주문 저장 순서는 서비스와 엔진이 보장한다.
- TX2는 [PaymentCommand](../app/src/main/java/io/timedeal/payment/domain/PaymentCommand.java)로 금액과 재요청을 판정한다. 기존 SHA-256 입력 형식과 멱등키를 유지한다. 만료 시각은 행 잠금 획득 후 SQL 조건으로 다시 확인한다.
- [Settlement](../app/src/main/java/io/timedeal/payment/domain/Settlement.java)는 승인 또는 명시적 거절과 거래 참조가 있어야 생성된다. 통신 오류나 잘못된 응답은 UNKNOWN으로 남기고 재조회한다. 서킷이 열렸거나 대기 한도를 초과하면 기존 상태를 유지한다.
- TX3은 [PaymentTransactions](../app/src/main/java/io/timedeal/payment/PaymentTransactions.java)에서 PAYING인 행만 갱신한다. 복구 워커와 최초 요청이 경합해도 먼저 처리한 결과를 재사용한다. 승인과 Outbox 저장, 거절과 재고 반환은 각각 함께 커밋한다. PG와 MySQL 사이 장애는 [기존 복구 절차](step3.md)로 처리한다.

## 검증

저장소 루트에서 JDK 21로 실행한다. 첫 명령은 도메인 코드가 java.base만으로 컴파일되는지 검사한다. 두 번째 명령은 DB 없이 결제 규칙을 검증한다.

```bash
javac --release 21 --limit-modules java.base -d target/domain-check app/src/main/java/io/timedeal/payment/domain/*.java
sh mvnw -q -Dtest=PaymentDomainTest test
```

전체 검증은 [스키마 001부터 003까지](local.md) 적용한 비어 있는 전용 MySQL, 전용 Redis와 Python 3이 필요하다. 테스트용 포트는 실제 로컬 설정에 맞춘다. PG 시뮬레이터와 내장 Kafka는 테스트가 시작한다.

```bash
MYSQL_PORT=13320 REDIS_PORT=16390 TIMED_TEST=true TWO_NODES=true sh mvnw -q package -DPAYMENT_IT=true
```

주문 단독 저장 거부, 상위 트랜잭션 내 결제 거부, HTTP 400·404·409 응답, 동시 재요청, 장애 후 재처리와 쿠폰 중복 방지를 확인한다. 이 단계에서는 DB 스키마와 HTTP 요청 형식을 변경하지 않았다. 도메인 분리 범위는 결제 요청과 결과 판정이며, 동시성 제어와 만료 판정에는 계속 MySQL 조건부 갱신을 사용한다.
