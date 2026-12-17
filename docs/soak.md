# Step 4-7 · 지속 부하와 정산 검증

[B 설정 18회 교차 실험과 재현 절차](benchmarks/sustained-capacity.md)는 모의 PG 연결 대기열 64를 고정하고 결제 복구 동시성 4·8과 구매자 유입률 30·35·40명/초를 비교한다.

[PG 지연·복구 동시성 실험](benchmarks/pg-grid.md)은 `--recovery-outage`로 첫 PG 호출 후 20~25초 구간에 503을 주입하며 부하 중 표본 간격을 약 2초로 단축한다. `--pg-delay-ms`는 조회와 승인 각각에 적용된다. `--pg-backlog`는 모의 HTTP 서버의 연결 대기열이고 `--pg-capacity`는 앱의 PG 호출 상한이다.

[실측 보고서](benchmarks/soak.md) · [k6 시나리오](../load/spike.js) · [실행기](../ops/soak.py) · [분석기](../ops/soak_report.py)

## 어떤 문제를 확인하는가

짧은 스파이크가 끝난 뒤에도 요청을 계속 받으면 연결이 반환되지 않거나 이벤트 소비가 서서히 밀릴 수 있다. 한 딜에서 일정한 간격으로 주문을 시작하고, 응답 이후의 결제 확정·발행·쿠폰 발급과 GC 후 메모리를 별도로 관찰한다.

기본 설정은 900초간 초당 8명의 신규 구매자, k6 사전 할당 VU 32개다. 구매자는 한 번만 참여한다. 각 구매자는 대기열에 입장해 한 개를 예약하고 10,000원을 결제한다. 재고는 목표 참여자보다 10초 분량 더 준비해 품절 후 결제 부하가 사라지는 것을 방지한다.

## 실행

Linux 또는 WSL, JDK 21, Python 3, k6, redis-cli와 Docker Compose v2가 필요하다. 저장소 루트에서 실행한다. 전용 DB의 deals 테이블과 Redis가 모두 비어 있어야 한다. 기존 앱이나 워커가 이 환경을 사용하지 않도록 한다.

```bash
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install -r ops/requirements.txt
sh mvnw -q -Dtest=PaymentDomainTest package
python3 -m unittest discover -s ops -p 'test_*.py'

project="rushguard-soak-$(date +%s)"
docker compose -p "$project" up -d --wait mysql redis
MYSQL_PORT=3306 REDIS_PORT=6379 python3 ops/soak.py --isolated-db --seconds 900 --rate 8
```

첫 출력 줄의 결과 디렉터리를 기록한다. 아래 예시에서 실행 ID를 해당 값으로 바꾼다. 애플리케이션과 브로커는 실행기가 정리한다. 실험용 DB는 정지 후에도 볼륨에 남는다.

```bash
MYSQL_PORT=3306 python3 ops/soak_report.py load/results/soak-실행ID --db-stages
docker compose -p "$project" stop mysql redis
```

- 기본 포트가 이미 사용 중이면 별도 로컬 MySQL과 Redis의 포트를 환경 변수로 전달한다. MySQL에는 001~003을 적용한다. 별도 비밀번호를 설정했다면 MYSQL_PASSWORD도 셸에 지정한다. k6가 PATH에 없으면 K6에 실행 파일 경로를 지정한다.
- 같은 Linux 환경에서 빌드해야 한다. 실행기는 Surefire XML에서 테스트 의존성 경로를 읽어 별도 KRaft 테스트 브로커를 띄운다. 브로커 기본 제한 시간 10분은 지속 부하 실행 시 부하 시간에 10분을 더한 값으로 바뀐다.
- 결제·타임딜 프로필의 앱 JVM 하나와 로컬 SQLite PG 시뮬레이터, Kafka 브로커를 임시 포트에 실행한다. Redis Lua 전략과 고정 입장 정책을 사용한다. 일반 주문 JVM과 장애 주입은 실행하지 않는다. 앱, PG, 브로커를 재사용하지 않으며 부하 시나리오에는 첫 호출 비용이 포함된다.
- 60~6,600초, 초당 1~200명을 지정할 수 있다. `--vus`는 1~256(기본 32), `--permits`는 초당 입장 허용량 1~200(기본 50)이다. [단계별 처리량 실험](benchmarks/capacity.md)에서는 포화 후의 실패도 집계한다. 한 시간 실험은 새 전용 환경에서 `--seconds 3600 --rate 8`로 실행한다. 측정 시간이 딜의 기본 유효 기간 2시간을 넘지 않게 제한했다. 초당 상한은 설정 가능 범위이며 처리량 보장값이 아니다.

## B·D 30분 교차 재현

B에서 입장 제어만 바꾸는 후속 실험은 [백프레셔 비교와 재현 절차](benchmarks/backpressure.md)를 따른다. `--payment-backpressure`를 지정한 회차에만 해당 제어가 켜진다.

[실측 보고서](benchmarks/endurance.md)와 같은 순서로 B D B D B D를 실행한다. 위의 빌드는 한 번만 하고 회차마다 새 전용 MySQL과 Redis를 준비한다. 아래 CASE는 해당 회차에 맞게 지정한다.

```bash
CASE=B
python3 ops/soak.py --isolated-db --coupon-case "$CASE" --timings --ledger-mode wal \
  --seconds 1800 --rate 40 --permits 50 --vus 128
```

부하 실패도 보존한다. 출력된 경로를 RUN에 지정하고 각 DB를 정지하기 전에 아래 두 명령을 순서대로 실행한다. 첫 명령은 기본 집계를 남긴다. 두 번째는 전체 주문과 발급이 일치할 때만 DB 구간별 지연을 추가한다. 미확정 주문이 남은 경우에는 기본 집계로 비교한다. 부하 중 Prometheus 수집 시간 초과는 해당 표본을 건너뛰고 실패로 기록한다.

```bash
python3 ops/soak_report.py "$RUN"
python3 ops/soak_report.py "$RUN" --db-stages
```

6개 결과 경로를 B1부터 D3까지 셸 변수에 지정한 뒤 집계한다.

```bash
python3 ops/endurance.py "$B1" "$D1" "$B2" "$D2" "$B3" "$D3" \
  --csv load/results/endurance.csv > load/results/endurance.json
```

## 측정과 통과 조건

| 구분 | 수집·판정 방법 |
| --- | --- |
| 유입과 지연 | k6의 일정 도착률 방식. 전체 구매 여정 p95 500ms 미만, p99 1,500ms 미만. 주문 요청 p95 300ms 미만, p99 1,000ms 미만. 시작 20%와 마지막 20%의 전체 여정 지연도 분리한다. |
| 누락·오류 | 기술 오류율과 dropped_iterations가 모두 0이어야 한다. 실행 경계의 1건 차이는 허용하되 완료된 반복 수와 예약 수가 같아야 한다. HTTP 202는 접수로 집계하고 정산에서 확정을 확인한다. |
| 자원 | Actuator Prometheus 원문, Redis INFO memory와 DBSIZE, 딜별 SQL 집계를 약 10초마다 저장한다. 표본 수는 초 단위 실행 시간의 9%를 내림한 값 이상, 표본 간격은 최대 25초다. Hikari 시간 초과 증가와 관측된 FAILED 이벤트는 0이어야 한다. |
| 비동기 처리 | 부하 종료 직후와 10초 간격으로 세 번 더 관찰한다. 마지막 표본에서 주문·결제·발급 수가 완료된 반복 수와 같고, DB 연결 대기·미확정 결제·미발행 이벤트가 없어야 한다. Kafka 소비 지연 지표가 누락되면 정상으로 간주하지 않는다. |
| 정산 | 마지막 표본 뒤 최대 60초간 DB 정산을 재확인한다. 주문과 PG 원장의 거래 ID·금액·상태·거래번호 집합을 양방향 대조한다. OUTBOX 발행, 소비 이력, 쿠폰, 재고 이력, Redis 잔량과 미완료 선점도 대조한다. 늦은 정산 성공이 30초 시점의 적체 실패를 지우지 않는다. |

`ops/soak.py`는 k6 및 원장 정산을 판정하고 `ops/soak_report.py`는 자원·표본·종료 시점까지 검사한다. 둘 다 종료 코드 0이어야 한다. 결과의 samples.jsonl은 원본 관측값, report.json은 k6와 정산 결과, series.csv와 summary.json은 분석 결과다. Git에는 집계한 결과만 저장한다.

## 판독 시 주의점

- 부하 구간의 앞뒤 각각 20% 표본에서 중앙값을 비교한다. GC 주기에 따라 힙 사용량이 오르내리므로 G1 Old Gen과 GC 후 생존 데이터, 스레드와 파일 수를 함께 본다. 짧은 관측으로 메모리 누수가 없음을 입증할 수 없다.
- `--db-stages`는 동일 실험 DB가 실행 중일 때 주문 생성, 결제 최종 갱신, 이벤트 발행, 쿠폰 발급 시각의 차이를 계산한다. DB를 정지한 뒤에는 이 옵션을 생략하고 로컬 파일만 분석할 수 있다. 이 경우 DB 구간 분석은 새 요약 파일에서 제외된다.
- SQL, Redis, JVM은 동시에 샘플링되지 않는다. 발행기와 지표 갱신 주기도 다르다. 순간 대기 건수보다 추세와 종료 후 잔량을 본다. SQL 집계 자체도 측정 부하다.
- 기본 Compose 배포에서 8080 포트를 사용하는 경우 [Grafana 지속 부하 대시보드](../infra/grafana/dashboards/soak.json)를 사용할 수 있다. 격리 실행기는 임시 포트에서 직접 지표를 읽는다. 대시보드의 주문 지연은 서버 히스토그램이며 k6의 전체 여정 지연과 측정 범위가 다르다. Redis 메모리는 실행기가 직접 수집한다.

## 결제 지연 재현

[지연 분석 결과](benchmarks/latency.md)에서 비교한 두 실행은 같은 앱 빌드와 k6 스크립트를 사용한다. 위의 환경 준비를 마친 뒤 아래 명령을 저장소 루트에서 실행한다. 다른 앱이 3306·6379를 사용 중이면 먼저 전용 포트를 확보한다. 매회 새 Compose 프로젝트로 시작하고 다음 실험 전에 기존 실험 서비스를 멈춘다. 결과 디렉터리는 첫 출력 줄을 보고 입력한다.

```bash
set -e
export MYSQL_PORT=3306 REDIS_PORT=6379
python3 ops/ledger_bench.py
for mode in legacy wal; do
  project="rushguard-$mode-$(date +%s)"
  docker compose -p "$project" up -d --wait mysql redis
  python3 ops/soak.py --isolated-db --timings --seconds 900 --rate 8 --ledger-mode "$mode"
  read -r -p "결과 디렉터리 경로 " root
  python3 ops/soak_report.py "$root" --db-stages
  python3 ops/soak_latency.py "$root"
  docker compose -p "$project" stop mysql redis
done
```

- `legacy`는 요청별 연결과 DELETE 저널을 사용한다. 기본값 `wal`은 프로세스별 연결 한 개와 WAL을 사용한다. 각 실험은 새 PG 파일을 만든다. 원장 파일 위치와 파일시스템을 두 실행에서 동일하게 유지한다.
- `--timings`는 로컬 진단용이다. 주문 ID와 모의 거래 키가 포함된 로그를 외부에 게시하지 않는다. 분석기는 동일 DB를 조회해 주문과 원장 시간을 연결하고 `latency.json`에 집계값만 기록한다. 승인 POST가 중복되거나 누락된 경우 일대일 비교를 중단한다.
- 승인 응답이 유실되면 k6의 최초 응답과 최종 정산에는 포함하고 동기 결제 구간 통계에서는 제외한다. `paymentWindows`의 orders와 paired 차이를 확인한다. 정상 승인 시나리오 전용이며 거절·장애 주입 실험은 별도로 진행한다.

## 쿠폰 소비 방식과 풀 격리 비교

[12회 실행 순서와 집계 방법](benchmarks/factorial.md)을 따른다. `--coupon-case`를 생략하면 앱 설정을 그대로 사용한다. 실험에서는 Kafka 소비자 1개와 연결 합계 8개를 고정한다. A·B는 공유 8개, C·D는 주 풀 7개와 전용 풀 1개다. A·C는 단건, B·D는 배치로 처리한다. 실험용 JAR은 이 옵션을 지원하는 동일 빌드를 사용하고 실제 적용 여부는 로그와 풀 지표로 확인한다. 이전 버전 JAR은 이 비교에 사용할 수 없다.
