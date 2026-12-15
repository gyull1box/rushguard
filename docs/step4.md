# Step 4 · 부하, 정산, 장애 분석

[측정 리포트](benchmarks/step4.md) · [반복 실험 데이터](benchmarks/step4.json) · [k6 코드](../load/spike.js)

승인 이후 발행과 쿠폰 적체를 별도로 측정한 결과는 [Step 4-1](benchmarks/relay.md)을 참고한다.

타임딜 재고 잠금이 일반 결제에 미치는 영향은 [Step 4-4 실험](benchmarks/isolation.md)과 [실행 가이드](traffic-isolation.md)에 정리했다.

Redis·MySQL 연결 단절, Kafka 정지, PG 장애와 승인 후 응답 유실은 [Step 4-5 실험](benchmarks/chaos.md)과 [장애 주입 가이드](chaos.md)를 참고한다.

고정 입장, 초기 발급 제한, 동시 입장 제한과 동적 제어의 차이는 [Step 4-6 실험](benchmarks/admission.md)과 [입장 정책](admission.md)에 정리했다.

일정한 주문 유입에서 자원 사용량과 종료 후 정산을 확인하려면 [Step 4-7 지속 부하 실행](soak.md)과 [관측 결과](benchmarks/soak.md)를 참고한다.

## 로컬 재현

전용 실험 DB와 PG 원장을 사용한다. 실행할 때마다 판매 기간 2시간, 단가 10,000원인 새 딜을 만들며 실험 이력은 보존한다. 주문이 남으면 빈 DB를 요구하는 Step 3 테스트와 환경을 분리한다. 프로젝트 루트에서 Java 21, Python 3, k6 1.2.3을 사용한다.

```bash
docker compose --profile payment up -d
docker compose ps -a
# topics가 종료 코드 0인지 확인한다.
PG_WAIT_MS=25 DEAL_QUEUE_PERMITS_PER_SECOND=80 ./mvnw spring-boot:run -Dspring-boot.run.profiles=payment
```

다른 셸에서 실행한다. 기본 MySQL 비밀번호를 바꿨다면 MYSQL_PASSWORD도 지정한다.

```bash
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install -r ops/requirements.txt
export K6_PROMETHEUS_RW_SERVER_URL=http://127.0.0.1:9090/api/v1/write
export K6_PROMETHEUS_RW_PUSH_INTERVAL=1s

# 워밍업
BUYERS=20 STOCK=20 VUS=4 python3 ops/run_load.py
# 매진 경합
BUYERS=120 STOCK=60 VUS=30 python3 ops/run_load.py
# 도착률 기반 스파이크
PROFILE=spike PEAK=80 VUS=240 MAX_VUS=240 STOCK=650 python3 ops/run_load.py
# PG 장애와 복구. 이 PG 인스턴스의 모든 거래에 적용되므로 단독 실행한다.
FAULT=down BUYERS=60 STOCK=60 VUS=20 python3 ops/run_load.py
# 등록과 예약 단계별 목표 판정
PHASE=queue BUYERS=5000 VUS=100 MIN_QUEUE_RPS=5000 python3 ops/run_load.py
PHASE=order BUYERS=500 STOCK=500 VUS=100 MIN_RESERVED_TPS=500 python3 ops/run_load.py
```

입장 80명/초 설정은 지속 예약 500 TPS보다 낮다. 예약 경로를 별도로 검사하려면 앱을 `--deal.queue.permits-per-second=800`으로 재시작한다. 40 VU로 주문 200건 워밍업 후 아래를 실행한다. 두 번째 목표도 실행하도록 셸의 자동 종료 옵션은 끈다. 임계값 미달 시 각 명령은 실패 상태를 반환한다.

```bash
PHASE=order VUS=40 BUYERS=200 STOCK=200 python3 ops/run_load.py
for i in 1 2 3; do
  PHASE=order VUS=40 BUYERS=1000 STOCK=1000 MIN_RESERVED_TPS=500 python3 ops/run_load.py
done
for i in 1 2 3; do
  PHASE=queue VUS=100 BUYERS=5000 MIN_QUEUE_RPS=5000 python3 ops/run_load.py
done
```

PyMySQL의 RSA 추가 의존성은 로컬 MySQL 초기 인증용이다. 실행 파일 경로는 K6, 대상은 BASE_URL, PG_URL, MYSQL_PORT로 지정한다. Prometheus가 없으면 K6_PROMETHEUS_RW_SERVER_URL을 설정하지 않는다. 출력은 load/results/딜ID.json에 저장된다. 종료 코드 99는 k6 임계값 미달이다. 정산이 실패해도 0으로 종료하지 않는다. 프로세스를 강제 중단하면 PG 모드를 `curl -X PUT http://127.0.0.1:8091/mode/normal`로 확인·복원한다.

로컬에 k6가 없다면 [딜 생성 SQL](../ops/create-deal.sql)로 딜을 만든 뒤 숫자 ID를 아래에 대입한다. 이 경로는 k6만 실행하므로 정산을 별도로 호출한다.

```bash
docker compose --profile load run --rm k6 run -o experimental-prometheus-rw \
  -e DEAL=1 -e BUYERS=40 -e VUS=10 /scripts/spike.js
python3 ops/reconciliation/check.py 1 --expected 20 --timeout 90
```

## 측정 경계

- burst는 고정한 사용자 수를 VU가 나누어 실행한다. spike는 초당 신규 구매자 수를 4초 동안 1→5, 1초 동안 5→PEAK, 5초간 유지, 4초 동안 PEAK→2로 변경한다. 반복 폴링으로 HTTP 요청 수는 구매자 수보다 커질 수 있다.
- queue는 최초 등록만, order는 입장과 재고 예약까지, payment는 결제 접수까지 실행한다. 앞 두 단계에서는 결제 정산을 생략한다. 주문 전용 실험은 5분 후 예약 만료 워커가 재고를 복구한다.
- technical_errors는 구매 시도 단위의 예상 밖 실패율이다. 입장 제한 429는 재시도하고 30초를 넘으면 실패한다. 409 중 SOLD_OUT만 품절로 처리한다. 202는 승인 완료와 분리해 deferred에 기록한다. 202가 많으면 정산 지연과 PG 지표를 함께 본다.
- order_ms는 예약 성공 HTTP 요청만 측정한다. payment_ms에는 202가 포함된다. admission_ms는 폴링 대기를 포함한다. reserved.rate는 성공 예약 건수를 전체 k6 실행 시간으로 나눈 값이다. 주문 서비스의 최대 처리량은 이 수치만으로 확정할 수 없다.
- dropped_iterations는 도착률 모델에서 시작하지 못한 시도다. 오류율 0%여도 드롭이 하나라도 있으면 실패한다. VU 부족, 부하 발생기 CPU, 입장 대기를 함께 확인한다.

## 정산

[검증기](../ops/reconciliation/check.py)는 한 딜의 재고와 주문을 읽기 전용 REPEATABLE READ 스냅샷으로 대조한다. 기본 90초 동안 250ms 간격으로 수렴을 확인한다. 이후 별도 PG의 거래 키별 상태·금액·참조 번호를 조회한다. DB와 PG가 하나의 분산 스냅샷을 공유하지 않으므로 부하가 끝난 딜에서 사용한다.

- 차감 재고 = PAID 주문 수 = APPROVED 결제 수 = 발급 쿠폰 수
- 승인 금액 합계 = 주문 가격 스냅샷 합계. 주문별 금액도 일치해야 한다.
- 승인 주문마다 PUBLISHED와 소비 이력, 쿠폰이 있어야 한다. 취소·만료에는 쿠폰이 없어야 한다.
- 자동 실행은 정상 및 복구 후 승인 예상 건수를 min(재고, 완료 시도 수)로 둔다. 빈 주문 집합은 실패한다. DECLINED를 의도한 별도 실험은 검증기에 --expected 0을 지정할 수 있다.
- PG 검사는 DB에 존재하는 주문의 거래 키를 기준으로 한다. DB에 대응 주문이 전혀 없는 PG 거래와 DLQ 자체의 전체 잔량은 별도 감사 범위다. [DLQ 확인](step3.md)을 병행한다.

## 대시보드와 로그

Grafana에서 [TimeDeal · 주문과 결제](http://127.0.0.1:3000/d/timedeal-load)로 이동한다. Prometheus가 호스트 앱 8080에 연결되어야 한다. Spring HTTP 히스토그램은 30초 구간 근사치이며 보고서의 k6 측정 구간과 다르다. PG 서킷 열림, 결과 불명과 미확정 건수, HikariCP 대기, 발행 대기·실패를 확인한다. 2초 간격 수집이므로 순간 피크를 놓칠 수 있다. 앱 전체 지표와 단일 딜 정산을 구분한다.

```bash
python3 ops/test_checks.py
python3 ops/summarize.py app.log --report load/results/딜ID.json
python3 ops/summarize.py app.log --report load/results/딜ID.json --model mistral
```

[로그 보조기](../ops/summarize.py)는 기본적으로 패턴별 줄 수와 수치만 출력한다. 모델을 명시하면 로컬 Ollama 11434에 정해진 집계만 전송한다. 원문, 주문 번호, 거래 키를 보내지 않는다. 이미 설치된 로컬 모델을 사용하며 모델을 내려받거나 유료 API를 호출하지 않는다. 같은 장애가 여러 패턴에 포함될 수 있다. 모델 제안은 운영 조치 전 메트릭과 대조한다.
