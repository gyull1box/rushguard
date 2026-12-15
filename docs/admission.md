# Step 4-6 · 동적 대기열 입장 제어

[비교 결과](benchmarks/admission.md) · [정책](../app/src/main/java/io/timedeal/queue/AdmissionPolicy.java) · [지표 수집](../app/src/main/java/io/timedeal/queue/AdaptiveAdmission.java) · [Redis Lua](../app/src/main/resources/lua/queue.lua)

## 적용 범위

타임딜에 들어오는 신규 입장권의 발급 속도와 활성 수를 제한한다. 이미 발급한 입장권은 회수하지 않는다. 입장권 TTL, 구매자별 폴링 제한과 Redis FIFO 순서는 그대로 유지한다. 결제, 복구 워커, 일반 주문은 이 대기열을 통과하지 않는다. 따라서 이미 입장한 고객의 결제와 별도 작업이 유발하는 DB 부하까지 차단하지는 못한다.

기존 설정은 고정 방식이다. [인프라](local.md)와 [결제 프로필](step3.md)을 준비한 뒤 타임딜 JVM에서 다음과 같이 활성화한다.

```bash
java -jar target/timedeal-0.1.0-SNAPSHOT.jar \
  --spring.profiles.active=payment,flash \
  --deal.queue.adaptive=true \
  --deal.queue.permits-per-second=50 \
  --deal.queue.capacity=100 \
  --deal.queue.burst=4
```

같은 대기열을 처리하는 노드는 같은 정책으로 실행한다. 원복할 때는 신규 유입을 멈추고 모든 타임딜 노드에서 adaptive와 burst 옵션을 제거한 뒤 재시작한다. Redis 대기열을 삭제할 필요는 없다.

하나의 딜에 DB 연결 8개를 사용하는 실험 환경에서 고정 동시 제한을 재현하려면 위 명령의 queue 옵션을 다음과 같이 교체한다. 다른 풀 크기와 상품 구성에는 다시 측정해 적용한다.

```bash
--deal.queue.adaptive=false --deal.queue.permits-per-second=50 --deal.queue.capacity=8 --deal.queue.burst=4
```

## 제어 주기

각 JVM이 약 250ms마다 Hikari 풀과 애플리케이션 지표를 읽는다. Prometheus 장애가 입장 경로로 번지지 않도록 프로세스 내부의 값을 사용한다. 부하가 높은 노드가 입장을 처리하면 해당 딜의 Redis 버킷에 낮은 한도를 500ms간 유지한다. 다른 노드는 이 구간에서 한도를 더 낮출 수 있다.

| 관찰 조건 | 다음 입장량 |
| --- | --- |
| DB 연결 대기자 존재, 풀 사용률 75% 이상, PG 서킷 열림 중 하나 | 즉시 초당 1명 |
| 주문 p95 500ms 초과, PG 미확정 비율 20% 이상, 미발행 Outbox 100건 이상 중 하나 | 최대 4회 평가당 한 번 절반으로 감소, 하한 1 |
| 대기자 없음, 서킷 닫힘 또는 반열림, 풀 사용률 50% 이하, p95 300ms 이하, 미확정 비율 10% 미만, Outbox 50건 이하 | 4회 연속 충족하면 최대치의 1/5만큼 증가, 최소 증가폭 1 |
| 두 구간 사이 | 현재 값 유지 |
| 스케줄러가 2초 넘게 새 값을 제공하지 못함 | 다음 표본까지 초당 1명 |

- 4회 평가마다 완료된 타임딜 주문 HTTP 처리 시간의 최근 최대 1,024건에서 p95를 계산한다. 요청 대기열에 머무른 시간은 포함하지 않는다. 지연된 요청이 아직 끝나지 않았을 때는 풀 사용률이 먼저 반응한다.
- PG 미확정 비율은 UNKNOWN 횟수를 결과가 확정됐거나 UNKNOWN이 된 호출 수로 나눈 값이다. 명시적 거절은 확정 결과다. 서킷·벌크헤드 차단은 분모에서 제외한다. 결제 프로필이 없거나 관측 건수가 없는 구간은 0으로 취급한다. 미발행 건수는 결제 워커가 약 2초마다 갱신하는 READY와 SENDING의 합계다.
- 동적 모드의 딜별 활성 상한은 설정된 capacity, 노드의 Hikari 최대 연결 수, 현재 초당 입장량의 최솟값이다. 한 딜의 입장권과 실제 사용 중인 커넥션은 일대일 관계가 아니다. 여러 딜이 동시에 열리면 각 딜이 별도 한도를 가지므로 전체 DB 사용량을 보장하지 않는다.
- burst는 Redis 토큰 버킷이 한 번에 보유할 수 있는 입장 수다. 설정을 생략하면 고정 모드는 초당 허용량, 동적 모드는 4를 사용한다. 버킷 충전 시 현재 허용량보다 큰 잔여 토큰은 잘라낸다.
- [Grafana 대시보드](../infra/grafana/dashboards/timedeal.json)에서 노드별 설정값 `admission_rate`, 주문 지연 `admission_order_p95_ms`, PG 비율 `admission_pg_failure_ratio`를 확인한다. 설정값은 실측 입장 TPS와 다르다. 2초 수집 간격에서는 짧은 변화를 놓칠 수 있다.

## 재현

Java 21, Python 3, ops/requirements.txt, k6, 전용 MySQL과 Redis가 필요하다. 기존 앱과 워커가 접속하지 않는 테스트 환경에서 실행한다. 실행기가 새 딜을 생성하고 결과와 DB 이력을 남긴다.

```bash
sh mvnw -q -Dtest=AdmissionPolicyTest test
sh mvnw -q package -DskipTests
MYSQL_PORT=3306 REDIS_PORT=6379 python3 ops/admission_benchmark.py --isolated-db
```

[실행기](../ops/admission_benchmark.py)는 각 방식의 JVM을 순차 실행하고 [k6](../load/admission.js)로 구매자별 대기열부터 예약까지 측정한다. 결과는 load/results/admission-*/results.json에 남는다. 예상하지 못한 오류나 재고 불일치가 발생하면 실패한다. 동적 모드는 추가로 장애 중 초당 허용량 1과 주문 503 응답 0건을 검사하고 매 회차 이후 허용량이 50으로 돌아오는지 확인한다.
