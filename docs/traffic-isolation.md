# Step 4-4 · 타임딜 재고 잠금이 일반 주문에 미치는 영향

같은 JAR을 두 JVM으로 나누고 요청이 들어오는 포트부터 분리한다. 이미 소진된 공용 Tomcat 스레드에 요청이 줄 서는 문제를 피하기 위해 컨트롤러 이전에 경로를 나눈다.

| 실행 프로필 | HTTP 포트 | Tomcat 최대 스레드 | Hikari 최대 연결 | 담당 |
| --- | ---: | ---: | ---: | --- |
| payment,shared | 8080 | 24 | 12 + 쿠폰 1 | 비교군. 두 판매 유형 모두 처리 |
| payment,flash | 8080 | 16 | 7 + 쿠폰 1 | 대기열·타임딜 주문·타임딜 결제·공통 워커 |
| payment,regular | 8082 | 8 | 4 | 일반 주문·일반 결제 |

shared 한 대와 flash + regular 두 대 중 하나를 선택한다. 기존 payment 단독 실행은 타임딜 전용이다. [쿠폰 소비 분리](benchmarks/coupon.md) 이후 위 표는 소비자를 켰을 때의 연결 예산이다. regular는 리스너를 시작하지 않는다. 기존 격리 실험은 소비자를 끈 상태에서 양쪽 합계를 12개로 맞췄다. 그 실험을 재현할 때는 flash 주 풀을 8개로 지정한다. 두 JVM의 메모리, GC, PG 클라이언트와 서킷 브레이커는 독립적이다. 일반 주문용 자원이 유휴 상태여도 타임딜이 빌릴 수 없다.

## 적용 순서

새 Compose 볼륨은 001~003을 자동 적용한다. 기존 볼륨은 [002](stock-recovery.md)까지 적용한 뒤 저장소 루트에서 다음 명령을 실행한다. 기존 애플리케이션은 일반 판매를 등록하기 전에 모두 중지한다. 003 적용 전까지 새 MySQL 헬스 체크가 실패할 수 있다.

```bash
docker compose up -d mysql
docker compose exec -T mysql sh -c 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -utimedeal timedeal' < infra/mysql/003-regular.sql
docker compose --profile payment up -d
sh mvnw -q package -DskipTests
```

두 터미널에서 각각 한 줄씩 실행한다. [기존 결제 설정](step3.md)의 로컬 PG와 Kafka를 사용한다.

```bash
java -jar target/timedeal-0.1.0-SNAPSHOT.jar --spring.profiles.active=payment,flash
java -jar target/timedeal-0.1.0-SNAPSHOT.jar --spring.profiles.active=payment,regular
```

일반 판매를 만들 때 아래 SQL을 같은 세션에서 실행한다. 기존 판매는 기본적으로 타임딜로 간주한다. 판매 도중 분류를 바꾸지 않는다.

```sql
START TRANSACTION;
INSERT INTO deals(title,price_krw,starts_at,ends_at)
VALUES ('regular',10000,UTC_TIMESTAMP()-INTERVAL 1 MINUTE,UTC_TIMESTAMP()+INTERVAL 2 HOUR);
SET @sale=LAST_INSERT_ID();
INSERT INTO regular_sales(deal_id) VALUES (@sale);
INSERT INTO inventory(deal_id,initial_qty,available_qty,version) VALUES (@sale,100,100,0);
COMMIT;
SELECT @sale;
```

- 일반 구매는 8082의 `POST /shop/{sale}/orders`에 X-Buyer-Id를 보낸다. DB에서 regular_sales 등록 여부를 검사한다. 대기열 없이 서버가 거래 UUID를 생성하며 비관적 락으로 재고를 차감한다. 같은 구매자의 반복 요청은 기존 주문을 반환한다.
- 타임딜은 8080의 [대기열과 주문 API](step2.md)를 사용한다. 대기열 자체는 DB에 접근하지 않으며 주문 단계에서 판매 유형을 확인한다.
- 결제는 주문을 생성한 포트로 `POST /orders/{orderId}/payments`를 전송한다. 구매자, Idempotency-Key, amountKrw는 기존 계약을 유지한다. 주문 소유자와 판매 유형을 DB에서 확인하며 잘못된 프로세스에 보낸 결제는 404를 반환한다. 게이트웨이는 신뢰할 수 있는 주문 정보로 라우팅하고 사용자 지정 헤더로 판매 유형을 결정하지 않는다.
- 연결 획득 실패나 재고 쿼리 시간 초과는 503을 반환한다. 결제 요청은 PG가 이미 승인했을 수 있으므로 동일한 멱등키로 상태를 확인한다. 무제한 즉시 재시도는 피한다.

## 장애 범위와 운영 한계

두 프로세스는 MySQL 서버, Redis와 PG 서버를 공유한다. 일반 주문은 Redis 대기열을 거치지 않지만 애플리케이션 시작 시 Redisson이 필요하다. 공통 복구·만료·Outbox·쿠폰 처리는 flash 프로세스에 남겨 두었다. flash 중단 시 일반 주문의 즉시 승인 경로가 살아 있어도 후속 발급과 복구는 지연된다. 일반 판매도 이 실험에서는 단일 수량, 구매자별 1회, 승인당 쿠폰 1장의 규칙을 따른다. 실제 쇼핑몰에서 장바구니나 일반 상품별 발급 정책을 적용하려면 별도의 정책 설계가 필요하다.

Prometheus에서 `hikaricp_connections_active`, `hikaricp_connections_pending`, `http_server_requests_seconds_count`를 traffic_lane 태그로 나누어 본다. 예를 들어 `sum by (traffic_lane) (hikaricp_connections_pending)`으로 연결 대기 수를 비교한다. 단일 프로세스 구성에서는 사용하지 않는 8082 타깃이 DOWN으로 표시된다. 요청 스레드가 포화되면 같은 포트의 지표 수집도 지연될 수 있다.

## 재현

[실험 결과](benchmarks/isolation.md)와 [실행 코드](../ops/isolation_benchmark.py)를 함께 본다. Linux 또는 WSL에서 Java 21, Python 3과 ops/requirements.txt, k6를 설치하고, 001~003만 적용한 **빈 전용 MySQL과 전용 Redis**를 준비한다. 다른 앱과 워커를 연결하지 않는다. 스크립트가 임시 포트에서 JVM과 PG 시뮬레이터를 실행하고 종료한다. 측정용 데이터와 미처리 이벤트는 남기므로 운영용 DB나 기존 결제 워커에 연결하지 않는다.

```bash
sh mvnw -q package -DskipTests
MYSQL_PORT=3306 REDIS_PORT=6379 python3 ops/isolation_benchmark.py --isolated-db
```

결과는 load/results/isolation-*/ 아래에 기록한다. k6가 PATH에 없으면 K6 환경 변수에 실행 파일 경로를 지정한다. 재실행에는 새 실험 DB가 필요하다.
