# 로컬 인프라 실행

Docker Engine과 Compose v2가 설치된 Linux 또는 WSL2 Ubuntu를 기준으로 한다. Windows의 C:\traffic은 WSL에서 /mnt/c/traffic이다. 첫 실행 시 공개 이미지 다운로드가 필요하다. 유료 서비스나 외부 API 키는 사용하지 않는다.

이전 버전의 MySQL 볼륨이 있다면 [재고 복구 가이드](stock-recovery.md)의 002와 [트래픽 격리 가이드](traffic-isolation.md)의 003 마이그레이션을 순서대로 적용한다.

```sh
cd /mnt/c/traffic
docker compose config -q
docker compose up -d
docker compose ps -a
docker compose logs topics
```

MySQL, Redis, Kafka의 healthy 상태와 topics의 Exited (0)을 확인한다. topics는 토픽 생성 후 종료하는 일회성 서비스다. 첫 초기화에는 시간이 걸릴 수 있다.

```sh
docker compose exec mysql mysql -utimedeal -p timedeal -e "SHOW TABLES"
docker compose exec redis redis-cli ping
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
curl -fsS http://127.0.0.1:9090/-/ready
curl -fsS http://127.0.0.1:3000/api/health
docker compose --profile load run --rm k6 version
```

기대 결과는 테이블 10개, PONG, payment.approved.v1과 payment.approved.v1.dlq, Prometheus 준비 완료, Grafana DB 정상, k6 버전 출력이다. Grafana Explore에서 Prometheus를 선택하고 `up{job="prometheus"}` 값 1을 확인한다.

| 서비스 | 호스트 접속 | Compose 내부 |
|---|---|---|
| MySQL | 127.0.0.1:3306 / timedeal | mysql:3306 |
| Redis | 127.0.0.1:6379 | redis:6379 |
| Kafka | 127.0.0.1:9092 | kafka:29092 |
| Prometheus | http://127.0.0.1:9090 | prometheus:9090 |
| Grafana | http://127.0.0.1:3000 | grafana:3000 |

MySQL 기본 계정은 timedeal / local-deal-only, Grafana는 admin / local-grafana-only다. 최초 기동 전 루트 .env에서 MYSQL_ROOT_PASSWORD, MYSQL_PASSWORD, GRAFANA_PASSWORD를 바꿀 수 있다. 이미 초기화한 볼륨의 계정에는 변경값이 자동 적용되지 않는다. 루프백 전용 실험 환경이며 Redis와 Kafka는 인증을 설정하지 않았다.

- Kafka는 브로커와 컨트롤러를 한 프로세스에서 실행한다. 파티션 6개, 복제 1개로 소비자 병렬성만 실험한다. 디스크 손실과 다중 브로커 장애 복구는 보장하지 않는다.
- Prometheus는 자체 지표와 2초 간격으로 앱의 Actuator 지표를 수집한다. 앱이 꺼져 있으면 timedeal 대상은 DOWN이다. WSL에서 앱도 같은 배포판에서 실행하고 컨테이너가 host.docker.internal:8080으로 접근할 수 있는지 확인한다. k6 결과 전송과 대시보드는 [Step 4 가이드](step4.md)를 참고한다.
- 포트 충돌은 `docker compose ps -a`와 `docker compose logs --tail 100`으로 진단한다. Kafka 외부 포트를 바꿀 때 HOST 광고 주소도 일치시킨다. Redis 메모리 상한 도달 시 키를 임의 삭제하지 않고 쓰기를 거절하므로 오류와 사용량을 함께 본다.
- `docker compose down`은 볼륨을 유지한다. SQL은 빈 MySQL 데이터 디렉터리에서만 적용된다. `docker compose down -v`는 DB, Redis, Kafka와 모니터링 데이터를 모두 삭제하므로 실험 전체를 폐기할 때만 사용한다.
- 재현 실험 전 `docker compose images`와 이미지 digest, CPU·메모리 제한, JVM 설정을 기록한다. MySQL 8.0과 Redis 7.2-alpine 태그는 패치 버전이 바뀔 수 있다.

## 디렉터리

```text
docker-compose.yml
infra/
  mysql/001-schema.sql
  mysql/002-stock-recovery.sql
  mysql/003-regular.sql
  prometheus/prometheus.yml
  grafana/datasource.yml
app/src/
  main/java/io/timedeal/     # 도메인별 queue, inventory, order, payment, coupon, outbox 예정
  main/resources/            # Spring 설정과 Lua 예정
  test/java/io/timedeal/     # 동시성·복구 통합 테스트 예정
pg-simulator/                # 독립 PG 프로세스 예정
load/                        # k6 시나리오 예정
ops/reconciliation/          # 정산 검증 예정
docs/
  architecture.md
  local.md
```

예약 실험은 [Step 2 가이드](step2.md)를 참고한다. 결제와 이벤트 처리에는 [Step 3 가이드](step3.md)의 payment 프로필을 사용한다. 해당 프로필에서 볼륨을 삭제하면 시뮬레이터의 PG 거래 원장도 삭제된다.
