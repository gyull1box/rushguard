# Step 4-5 · 장애 주입과 결제 복구

[결과 리포트](benchmarks/chaos.md) · [실행기](../ops/chaos.py) · [연결 차단 장치](../ops/fault_link.py) · [테스트 브로커](../ops/ChaosBroker.java)

## 실행

Linux 또는 WSL에서 저장소 루트 기준으로 실행한다. Java 21과 Python 3, ops/requirements.txt의 의존성, Compose v2가 필요하다. 전용 MySQL과 Redis만 띄운다. 기존 앱과 워커를 연결하지 않는다. 아래 예시는 3306과 6379가 비어 있어야 한다. 기존 인스턴스가 사용 중이면 별도 포트의 빈 테스트 환경을 지정한다.

```bash
sh mvnw -q -Dtest=PaymentDomainTest package
python3 -m unittest discover -s ops -p 'test_*.py'
project="timedeal-chaos-$(date +%s)"
docker compose -p "$project" up -d --wait mysql redis
MYSQL_PORT=3306 REDIS_PORT=6379 python3 ops/chaos.py --isolated-db
docker compose -p "$project" stop mysql redis
```

빌드와 실험은 같은 Linux 환경에서 한다. 실행기가 PaymentDomainTest의 Maven Surefire XML에서 테스트 클래스 경로를 읽어 KRaft 브로커를 띄운다. 애플리케이션 JAR에 브로커를 포함하지 않는다. MySQL 비밀번호를 바꾼 경우 MYSQL_PASSWORD를 Python과 앱에 함께 전달한다. 새 볼륨은 001~003을 자동 적용한다. 매 실행 시 빈 DB가 필요하며 실험이 끝나도 SQL 데이터가 남는다. `--isolated-db`는 전용 환경을 사용한다는 명시다. 실행기는 deals가 비어 있는지 검사하지만 다른 클라이언트의 접속까지 감지하지는 않는다.

## 주입 범위

- flash와 regular 프로필의 JVM을 독립 포트에 띄운다. Step 4-4의 측정과 달리 타임딜은 Lua 선점을 사용하며 공통 복구 워커, Kafka 소비자와 Outbox 발행기를 켠다.
- MySQL과 Redis에는 각각 루프백 TCP 프록시를 둔다. 차단 시 두 앱의 기존 연결을 끊고 새 연결을 거부한다. 검증용 MySQL 연결은 직접 연결이라 단절 중에도 커밋된 상태를 읽을 수 있다. DB 서버 중단, 디스크 파손, Redis 데이터 소실은 이 테스트의 주입 범위 밖이다. Redis 프로세스 종료와 JVM 강제 종료는 [재고 복구 실험](stock-recovery.md)에 있다.
- Kafka는 실행기가 직접 시작한 단일 브로커 JVM에만 SIGSTOP을 보내고 finally에서 SIGCONT로 재개한다. ACK 타임아웃 이후 READY 재전환과 미발급을 관찰한다. 영구 장애로 FAILED가 된 이벤트의 수동 복구와 다중 브로커 선출은 검증하지 않는다.
- 로컬 PG 시뮬레이터는 lost에서 원장 기록 후 응답을 끊고, down에서 503을 반환한다. slow에서는 승인 직후 3초 동안 응답을 보류한다. 이때 SQLite 원장 기록을 감지하면 MySQL을 차단해 앱의 타임아웃 처리까지 실패시킨다.

## 판정 기준

Redis 복구는 실제 입장권 발급으로 확인한다. 앱 헬스 체크가 먼저 성공하더라도 연결 풀이 아직 준비되지 않을 수 있다. 결제 시작 전 MySQL 단절 시 실험 클라이언트는 복구 후 같은 키로 최대 5회 시도한다. 503을 받으면 250ms부터 대기 시간을 두 배씩 늘리고 200 또는 202를 받으면 멈춘다. 앱 내부에 자동 결제 재시도를 추가하지 않았다.

실행마다 `load/results/chaos-*/`에 프로세스별 로그, PG 원장, 완료한 사례의 cases.json을 남긴다. 전체 검증을 통과할 때만 report.json을 쓴다. 오류 시 종료 코드와 로그를 함께 확인한다.

1. 결제 미확정 시 재고가 임의로 반환되거나 쿠폰이 먼저 발급되지 않아야 한다. 장애 전 주문 ID와 최종 DB 주문 ID 집합을 비교한다.
2. [정산기](../ops/reconciliation/check.py)로 딜별 차감량, 주문 가격, 결제 금액, PG 거래번호, Outbox 발행과 쿠폰 소비 이력을 확인한다. 일반 주문은 Redis 장애 중 별도 정산하므로 타임딜 사례별 합과 전체 합이 한 건 차이 난다.
3. 복구 뒤 타임딜 결제를 같은 키로 재요청하고 최초 PG 거래번호와 비교한다. 마지막에 DB와 PG 원장 전체를 양방향으로 비교해 DB에 없는 추가 승인도 탐지한다.
4. DB 단절 전 이미 승인된 거래와 결제 시작 전에 실패한 거래는 구분한다. 503만으로 승인 여부를 추정하지 않는다. 고객에게는 기존 주문 ID와 멱등키를 유지하도록 안내한다. 신규 주문이나 새 키로 재결제하지 않는다.

복구 시간은 장애 해제부터 해당 딜의 DB·PG 정산 통과까지의 관측값이다. 재고·결제 상태를 약 250ms 간격으로 확인하며 HTTP 비용과 워커 대기 시간이 포함된다. Redis는 재입장과 새 주문, MySQL 선차단은 클라이언트 재시도를 포함한다. 복구 후 검증용 재요청 시간은 제외한다. 기준 사례는 정상 승인 응답 이후부터 측정한다.
