# Step 4-2 · Redis 재고 자동 복구

MySQL의 `inventory.available_qty`와 `version`이 판매 가능 수량의 기준이다. Redis는 주문이 DB에 몰리기 전에 수량을 선점한다. 반환 알림이 두 번 도착해도 수량을 두 번 더하지 않도록 버전과 잔량을 함께 반영한다.

## 기존 로컬 환경에 적용

현재 버전으로 올릴 때는 아래 002 적용 후 [003 판매 유형](traffic-isolation.md)도 적용한다. 장애 실험용 DB도 세 스크립트가 모두 필요하다.

신규 MySQL 볼륨은 [로컬 실행 절차](local.md)에서 001부터 003까지 자동 적용한다. 기존 볼륨에서는 이전 앱의 신규 유입을 막고 진행 중인 주문과 결제를 마무리한 뒤 모든 이전 인스턴스를 중지한다. 저장소 루트의 Bash에서 아래 명령을 실행한다. MySQL이 연결을 받기 시작한 뒤 두 번째 명령을 실행한다. 002가 없으면 그전까지 헬스 체크가 실패할 수 있다.

```bash
docker compose up -d mysql
docker compose exec -T mysql sh -c 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -utimedeal timedeal' < infra/mysql/002-stock-recovery.sql
docker compose ps mysql
```

[002 SQL](../infra/mysql/002-stock-recovery.sql)은 두 테이블을 추가한다. 기존 7개 테이블 환경에서 두 번 적용해 9개 테이블을 확인했다. 볼륨은 유지한다. 과거 주문 이력과 구버전 미완료 선점은 이관하지 않으므로 새 딜 ID로 검증한다. 구버전과 신버전을 동시에 실행하지 않는다. [예약](step2.md)과 [결제](step3.md) 절차를 따른다.

## 복구 규칙

1. 네 전략 모두 주문을 저장하는 트랜잭션에서 `stock_movements`에 RESERVE(-1)를 기록한다. 결제 거절과 예약 만료는 각각 DECLINE(+1), EXPIRE(+1)을 기록한다. 딜별 버전과 주문별 증감 방향에 유일성 제약을 둔다. 주문 한 건당 한 개를 판매한다.
2. Lua 전략은 캐시 초기화 시 첫 선점 전에 별도 트랜잭션으로 딜별 `stock_recovery` 작업을 등록한다. JVM이 선점 직후 종료돼도 작업이 남는다. [Lua](../app/src/main/resources/lua/stock.lua)는 Redis 시각으로 15초 기한을 정하고 입장권별 시도 ID를 저장한다. 늦게 도착한 이전 시도의 콜백은 새 선점을 해제할 수 없다.
3. 커밋 후 최신 DB 잔량을 반영하고 롤백 시 해당 선점만 푼다. 오래된 버전은 무시하고 같은 버전은 재적용할 수 있다. 반환 시에는 DB 트랜잭션 안에서 복구 작업도 깨운다. Redis 반영 실패 시 DB 커밋은 유지한다.
4. [복구 워커](../app/src/main/java/io/timedeal/inventory/StockRecovery.java)는 기본 활성화되며 1초 간격으로 최대 32건을 처리한다. 여러 노드가 SKIP LOCKED로 작업을 나누고 30초 임대 토큰으로 늦은 완료 처리를 거른다. 성공하면 5초 뒤 재점검하고 딜 종료 후 선점이 없으면 대기 상태로 전환한다. 실패 시 2초부터 최대 64초까지 간격을 늘려 재시도한다.

Redis 잔량은 `max(0, 반영한 DB 잔량 - 남은 선점 수)`다. 만료 항목은 한 번에 최대 128건 정리한다. DB 커밋 후 콜백이 유실되면 선점 만료까지 실제보다 적게 팔 수 있다. 반대로 Redis 유실이나 장시간 DB 지연으로 선점이 사라져도 MySQL 재고 조건과 주문 중복 제약이 최종 방어선이다. 15초는 선점 기한이며 주문 취소 기한과 독립적이다. PAYING 주문은 자동 반환하지 않는다. Redis 장애 동안 신규 입장이 제한되며 대기열 순번과 미커밋 선점은 이 작업으로 복원할 수 없다.

## 장애 확인

`stock.sync.deferred`는 즉시 반영 실패, `stock.repair.failure`는 워커 실패, `stock.repair.success`는 정상 주기 점검을 포함한 동기화 성공 횟수다. 실패가 누적되면 Redis 연결과 키 타입, 워커 활성 여부를 확인한다. 아래 예시에서 123을 딜 ID로 바꾼다.

```sql
SELECT i.available_qty, i.version, r.failures, r.next_run_at, r.last_success_at
FROM inventory i LEFT JOIN stock_recovery r USING (deal_id) WHERE i.deal_id=123;
SELECT inventory_version, order_id, reason, delta, available_after
FROM stock_movements WHERE deal_id=123 ORDER BY inventory_version;
```

```bash
docker compose exec -T redis redis-cli HMGET 'deal:{123}:stock' version base left
docker compose exec -T redis redis-cli ZCARD 'deal:{123}:stock:pending'
```

요청이 끝나고 선점이 0건이면 Redis 버전과 잔량이 MySQL과 일치해야 한다. 보정 중 키를 개별 삭제하거나 수량을 직접 가산하지 않는다.

## 재현 및 결과

Linux 또는 WSL에서 Java 21, Redis 서버와 CLI, ops/requirements.txt의 Python 의존성을 준비한다. 001부터 003까지 적용한 전용 MySQL을 사용한다. 예시 포트 13320은 전용 인스턴스에 맞춘다. [장애 실험](../ops/stock_crash_test.py)은 직접 띄운 JVM과 Redis만 강제 종료한다. 딜이 있으면 중단하며 실행 후 검증용 딜이 남는다. 검증문을 비활성화하는 Python -O 옵션은 사용하지 않는다.

```bash
sh mvnw -q package -DskipTests
MYSQL_PORT=13320 python3 ops/stock_crash_test.py --isolated-db
```

WSL의 MySQL 8.0.44와 Redis 7.2.17에서 초기 재고 10개로 한 번 측정했다. Kafka 리스너는 비활성화했다.

| 장애 주입 | 관측 결과 | 측정 구간 |
| --- | --- | --- |
| 첫 주문 확정 후 두 번째 주문의 DB 행을 잠그고 Redis 잔량 8에서 JVM 강제 종료 | 잔량 9, 선점 0, 주문 1건 | 새 JVM 실행 직전부터 복구 확인까지 16.21초 |
| Redis 종료 후 첫 예약의 만료 시각을 앞당기고 DB 반환과 워커 실패 확인 | 빈 Redis에 잔량 10, 버전 2 복원. 이력 2건, 증감 합계 0 | Redis 재기동 후 응답 가능 시점부터 복구 확인까지 1.85초 |

두 수치는 단일 장애 실험의 관측값이다. 부하 상황의 복구 시간 상한이나 p99를 추정할 수 없다. 거래마다 이력 쓰기가 추가되고 활성 딜 수에 따라 점검 쿼리가 늘어나므로 기존 처리량 수치를 새 버전에 그대로 적용하지 않는다.
