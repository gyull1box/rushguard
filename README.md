# RushGuard

선착순 타임딜 주문·결제 엔진. Java 21과 Spring Boot 3 MVC에서 재고 경합, 결제 중복 요청, Kafka 발행 지연과 장애 복구를 로컬에서 재현한다.

```text
구매자 → Redis FIFO 대기열 → 주문·재고 예약(MySQL) → PG 시뮬레이터
                                ↑                     ↓
                           만료·반환 ← 결제 확정 + Outbox → Kafka → 쿠폰
```

## 시작하기

Java 21, Docker Compose v2를 준비한다. 처음 실행할 때는 [로컬 설정](docs/local.md)을 확인한다. 기존 볼륨은 001~003 스키마가 필요하다.

```bash
docker compose --profile payment up -d
sh mvnw -q package -DskipTests
java -jar target/timedeal-0.1.0-SNAPSHOT.jar --spring.profiles.active=payment,flash
```

[주문 예약](docs/step2.md)과 [결제 API](docs/step3.md)의 예제로 동작을 확인한다. PG는 로컬 시뮬레이터이며 사용자 식별 헤더는 실험용이다. 기본 비밀번호와 설정은 로컬에서만 사용한다.

## 실험과 근거

| 질문 | 구현 및 검증 |
| --- | --- |
| 한정 수량을 여러 서버에서 어떻게 지키는가? | [재고 전략 4종](docs/step2.md) · [Redis 복구](docs/stock-recovery.md) |
| PG 호출과 DB 잠금을 어떻게 분리하는가? | [트랜잭션 경계](docs/domain-boundaries.md) · [Outbox 처리량](docs/benchmarks/relay.md) |
| 타임딜 재고 잠금이 일반 결제로 번지는가? | [공유·격리 비교](docs/benchmarks/isolation.md) |
| 고객에게 503이 반환돼도 결제됐을 수 있는가? | [장애 주입](docs/chaos.md) · [PG 원장 대조 결과](docs/benchmarks/chaos.md) |
| 서버 부하에 따라 입장량을 줄이면 무엇이 달라지는가? | [동적 제어 규칙](docs/admission.md) · [고정 방식과 비교](docs/benchmarks/admission.md) |
| 부하 후 주문·승인·쿠폰 수량이 일치하는가? | [k6 실행과 정산](docs/step4.md) · [측정 결과](docs/benchmarks/step4.md) |
| 지속 부하에서 메모리와 미처리 이벤트가 누적되는가? | [지속 부하 재현](docs/soak.md) · [15분 관측 결과](docs/benchmarks/soak.md) |

측정값은 로컬 실험 조건에 종속된다. [아키텍처](docs/architecture.md)와 [실서비스 적용 시 고려사항](docs/production-review.md)을 함께 참고한다.
