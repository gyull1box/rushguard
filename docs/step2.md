# Step 2 · 선착순 입장과 주문 예약

Java 21, Maven Wrapper 3.9.11, Spring Boot 3.5.7 MVC를 사용한다. [인프라 가이드](local.md)의 MySQL과 Redis만 필요하다. 앱은 호스트에서 실행한다. 아래 명령은 저장소 루트의 Bash 기준이다. Windows에서는 mvnw.cmd와 PowerShell 환경 변수 문법을 쓴다.

## 실행과 재현

```bash
docker compose up -d --wait mysql redis
docker compose exec -T mysql sh -c 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -utimedeal timedeal' < ops/create-deal.sql
STOCK_STRATEGY=PESSIMISTIC ./mvnw spring-boot:run
```

MySQL 초기 비밀번호를 변경했다면 셸에도 MYSQL_PASSWORD를 지정한다. Compose의 .env는 호스트에서 시작한 Java 프로세스에 자동 적용되지 않는다. 기본 포트는 MYSQL_PORT=3306, REDIS_PORT=6379다. Prometheus 수집은 [로컬 설정](local.md)을 참고한다.

```bash
# 출력된 deal_id로 바꾼다.
deal=1
curl -i -X POST "http://localhost:8080/deals/$deal/queue" -H "X-Buyer-Id: 501"
# position > 0이면 잠시 후 동일 요청을 반복한다. position=0이면 입장 가능하다.
token='응답의 admissionId'
curl -i -X POST "http://localhost:8080/deals/$deal/orders" \
  -H "X-Buyer-Id: 501" -H "X-Admission-Id: $token"
```

X-Buyer-Id는 로컬 부하 실험용 가상 사용자다. 인증이 없으므로 외부에 노출하지 않는다. queue는 DB를 조회하지 않으며 유효한 딜 ID를 사용해야 한다. 판매 시간은 주문 트랜잭션에서 확인한다. 기존 주문은 같은 딜과 구매자로 재요청하면 기존 영수증을 반환한다. 매진은 409 SOLD_OUT, 판매 종료는 409 DEAL_CLOSED, 잘못된 입장권은 403, 요청 제한은 429다. Lua 선점 처리 중인 중복 요청은 409 IN_PROGRESS가 될 수 있다. 503은 기술 오류로 집계한다.

## 입장 제어

- [queue.lua](../app/src/main/resources/lua/queue.lua)는 Redis 시간 기준 토큰 버킷 두 개를 쓴다. 기본값은 구매자당 초당 5회, 딜당 초당 입장 50명이다. 각 버킷의 최대 순간 허용량은 1초치다.
- 같은 딜의 모든 키는 동일 해시 태그를 쓴다. 기존 순번 조회, INCR, ZADD, ZPOPMIN과 입장권 발급을 한 번의 스크립트로 처리한다. 한 요청이 대기열 선두 한 명을 전진시킨다. 폴링이 멈추면 발급도 멈춘다.
- 기본 활성 입장권은 최대 100개다. 만료는 30초 후이며 ZSET의 만료 시각으로 검증한다. 정리 지연 중에도 만료된 토큰은 거부한다. 성공 시 같은 토큰만 해제한다. 딜 키는 24시간 활동이 없으면 만료된다. 중도 이탈한 대기자가 잠시 입장 슬롯을 점유할 수 있다.
- FIFO는 입장 순서에 적용한다. 입장권 검증을 통과한 요청은 유효 시간 내에 처리를 시작한 것으로 간주한다. DB 커밋 순서는 달라질 수 있다.

## 동시성 실험

```bash
# MySQL/Redis 사용에 명시적으로 동의한 실행에서만 통합 테스트가 활성화된다.
TIMED_TEST=true ./mvnw test
# 두 번째 Spring Boot JVM을 자동 실행해 노드 간 Redisson과 입장권을 검증한다.
TIMED_TEST=true TWO_NODES=true ./mvnw test
# 다른 경합 조건으로 직접 예약 메서드를 비교한다.
TIMED_TEST=true ./mvnw test -Dtest=ReservationTest#race -Dworkers=12 -Drequests=200 -Dstock=50
```

테스트는 별도의 무작위 딜 ID와 Redis 키를 사용하고 종료 시 해당 데이터만 제거한다. 통합 테스트를 활성화하지 않은 일반 빌드는 외부 DB를 사용하지 않는다. 두 JVM 테스트는 JDK 21과 별도 JVM을 실행할 메모리가 필요하다. 테스트용 앱은 루프백 임의 포트를 사용한다.

| STOCK_STRATEGY | 동작 | 비용과 실패 처리 |
|---|---|---|
| PESSIMISTIC | JPA PESSIMISTIC_WRITE 후 엔티티 차감과 flush | 같은 행에 대한 접근이 직렬화된다. |
| OPTIMISTIC | JPA로 버전 조회 후 version 일치 조건으로 SQL 갱신 | 충돌마다 새 TX를 열며 지터를 둔다. 최대 재시도 24회, 충돌 시 경과 5초 이상이면 중단한다. |
| REDISSON | 딜별 tryLock 후 TX 시작, 완료 후 unlock | 최대 3초 대기한다. 소유권 상실 시에도 DB에서 잔량을 검사한다. |
| LUA | Redis 원자적 선점 후 DB 조건부 차감 | 매진 요청을 조기에 거절한다. DB 확정 롤백일 때만 선점을 반환한다. |

전략은 서버 시작 시 고정하며 동일 딜에서 섞지 않는다. 새 실험은 새 딜로 시작한다. 모든 전략이 같은 MySQL 트랜잭션 안에서 재고를 차감하고 주문을 저장한다. 중복 주문으로 삽입이 실패하면 차감도 취소된다. 커밋된 예약 한 건당 version이 1 증가한다.

BENCH 행은 대기열과 HTTP를 제외한 예약 메서드 측정치다. commits/s는 전체 경합 시간 대비 실제 성공 건수다. p95와 p99에는 매진 응답도 포함한다. 클래스 초기화, JIT, 순서, 가상화와 풀 대기가 반영되는 짧은 테스트이므로 전략의 우열이나 서비스의 지속 TPS를 입증하지 않는다. 부하 시험에서는 준비 구간을 제외하고 성공과 매진을 분리해야 한다.

## 재고 복구

[Step 4-2](stock-recovery.md)에서 MySQL 변경 이력과 자동 보정 워커를 추가했다. Lua 선점은 15초 동안 유효하며, DB 커밋 후 최신 버전과 잔량을 동기화한다. 재고 반환은 결제 거절 또는 미결제 예약 만료가 확정된 경우에만 실행한다. 선점 키 한 개만 임의 삭제하면 진행 중인 선점과 어긋날 수 있으므로 장애 시 복구 작업과 이력을 먼저 확인한다.
