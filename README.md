# Flink D1 Retention Lab

가상의 게임에서 설치·접속 로그가 외부에서 들어올 때, 설치 코호트의 D1 리텐션을
계속 갱신하는 작은 실험 저장소다. Python이 Kafka에 JSON 로그를 보내고,
Flink가 유저 상태와 코호트 집계를 유지하며 PostgreSQL에 현재 값을 쓴다.

출발 질문은 다음과 같다.

> 12월 7일 설치한 유저가 12월 8일에 처음 접속하면,
> 12월 7일 코호트의 D1 리텐션을 그때 갱신할 수 있을까?

## 실행

필요 환경: Docker Compose v2, Python 3.10 이상, Docker 가용 메모리 약 4GB.
Java·Maven은 컨테이너 안에서 실행한다. 외부 계정·API 키는 필요 없다.

```sh
docker compose build
python3 -m unittest discover -s tests -v
python3 lab.py verify
```

`verify`는 실제 Kafka·Flink·PostgreSQL을 실행해 로그를 단계별 전송한다.
각 단계의 집계를 출력하고 별도 Python 배치 조인 결과와 비교한다.
체크포인트 후 TaskManager를 강제 종료·복구하는 단계도 포함하며 보통 수 분 걸린다.
종료 시 이 실습 컨테이너 4개를 중지하고 `results/latest`에 결과·로그를 남긴다.

기존 실습 컨테이너가 있으면 새 실행은 중단한다. 결과를 보관한 뒤 다음 명령으로 초기화한다.

```sh
python3 lab.py reset
python3 lab.py verify
```

`reset`은 Compose 프로젝트 `flink-retention-lab`의 컨테이너·데이터·체크포인트 볼륨을 삭제한다.
호스트에는 Flink REST만 `127.0.0.1:18082`로 노출하고 Kafka·DB는 Compose 내부에서 연결한다.
DB의 `local-lab-only`는 공개된 로컬 예제 암호다.

## 로그를 직접 보내며 보기

```sh
python3 lab.py reset       # 이전 실행 데이터가 있을 때
python3 lab.py start
python3 lab.py send examples/installs.jsonl
python3 lab.py send examples/first_return.jsonl
python3 lab.py status
python3 lab.py send examples/login_before_install.jsonl
python3 lab.py send examples/late_install_d.jsonl
python3 lab.py status
python3 lab.py stop
```

`send`는 JSON Lines 파일을 Kafka에 기록한다. Kafka 응답은 DB 반영 완료 응답이 아니다.
`status`로 현재 값을 다시 조회할 수 있다. 실행 중 [Flink UI](http://127.0.0.1:18082)에서
상태와 체크포인트도 볼 수 있다. 다른 프로세스가 `retention-events` 토픽에 같은 계약의 JSON을
넣어도 처리되므로 예제 파일에 한정된 입력 인터페이스는 아니다.

Docker 인증 도우미 문제를 분리하려면 `lab.py`의 서브명령 앞에
`--docker-config <directory> --docker-host <socket-url>`을 선택적으로 줄 수 있다.
기존 인증정보를 복사하거나 계정 설정을 변경할 필요는 없다.

## 리텐션 정의

```text
cohort_date = 설치 이벤트의 Asia/Seoul 날짜
activity_date = cohort_date + 달력상 1일
D1 = 해당 날짜에 접속한 코호트의 고유 유저 수 / 코호트 설치 유저 수
```

- 식별자는 `(game_id, user_id)`다. 게임이 다르면 같은 user_id도 별개다.
- 설치 다음 날의 첫 접속만 분자를 늘린다. 같은 날 반복 접속·전송 재시도는 늘리지 않는다.
- 날짜는 로그의 `event_time`에서 계산한다. 수신 시각·호스트 시간대는 집계 날짜를 결정하지 않는다.
- 설치 로그보다 접속이 먼저 오면 접속 날짜를 보류했다가 설치와 연결한다.
- 늦은 설치가 들어오면 분모도 바뀐다. 따라서 진행 중인 비율은 감소할 수도 있다.
- 같은 유저의 처음 수용한 설치를 canonical install로 취급한다. 다른 날짜의 설치는
  `conflicting_install`로 기록한다. 재설치·어트리뷰션 정정 정책은 별도 설계 대상이다.
- `(game_id, user_id, event_id)` 재전송은 첫 payload를 유지한다. 같은 ID의 다른 종류/시각은
  `conflicting_event`로 분리한다. 재시도 이벤트 ID가 달라도 유저별 D1 중복은 별도로 막는다.

## Flink가 맡는 역할

```mermaid
flowchart LR
  P[외부 로그를 가정한 Python producer] --> K[Kafka]
  K --> U[Flink: 게임·유저별 설치일과 접속 여부]
  U --> C[Flink: 게임·코호트별 설치/복귀 집계]
  C --> D[PostgreSQL 현재 리텐션]
  U --> A[중복·보류·충돌·집계 사유 기록]
```

1. `UserRetention`은 설치일, D1 복귀 여부, 설치 전 접속 날짜, 처리한 이벤트 서명을
   Flink `ValueState`/`MapState`로 보관한다.
2. 새로운 설치나 첫 D1 복귀가 확정될 때 코호트 증분을 내보낸다.
3. `CohortTotals`는 코호트 합계를 상태로 보관하고 변경마다 결과를 내보낸다.
4. JDBC가 `(game_id, cohort_date)` 키에 설치·복귀 수의 절댓값을 UPSERT한다.
   퍼센트는 DB view에서 두 정수로 계산한다.

이 job은 일별 윈도우 종료를 기다리지 않는다. 이벤트 시각을 업무 날짜로 사용하지만
watermark·이벤트 시간 타이머로 마감하지 않는다. 상태가 남아 있는 동안 늦은 로그도 과거 결과를
보정한다. ‘지연 허용 5초 후 D1을 확정’ 같은 정책은 사용하지 않는다.

## 실제 확인하는 흐름

합성 이벤트 25개를 다음 순서로 전달한다. 날짜는 2026년이다.

| 단계 | alpha 12/7 코호트의 기대 결과 |
|---|---|
| a·b·c 설치 | 0/3 = 0% |
| a의 D1 접속·재전송·반복 접속 | 1/3 = 33.3333% |
| d·f가 설치 로그보다 먼저 D1 접속 | 기존 1/3 유지, 접속 보류 |
| d의 늦은 설치 | 2/4 = 50% |
| e의 늦은 설치·접속 없음 | 2/5 = 40% |
| 체크포인트 완료 후 b 복귀·DB 반영 | 3/5 = 60% |
| 작업자 SIGKILL·정지 중 c 복귀와 중복 전송 | Kafka에 기록, Flink 복구 대기 |
| 같은 체크포인트 복구·재처리 | 4/5 = 80% |
| f의 설치 도착 | 복구한 보류 접속과 연결, 5/6 = 83.3333% |
| e의 12/9 00:00 KST 접속 | D2이므로 기존 값 유지 |
| 뒤늦게 e의 12/8 23:59:59 KST 접속 도착 | 과거 D1에 반영, 6/6 = 100% |
| 이벤트 payload 충돌·설치 재전송·설치 날짜 충돌 | 기존 값 유지, 사유 기록 |

별도 beta 게임의 같은 유저 ID, 12/6 설치 코호트도 함께 대조한다.
기준 구현은 전체 입력에서 설치 테이블과 고유 접속 날짜 집합을 만든 뒤 배치 조인한다.
Flink의 증분 카운터 코드를 재사용하지 않는다.

## 파일

| 파일 | 역할 |
|---|---|
| `src/main/java/.../RetentionJob.java` | 입력 계약, 유저 상태, 코호트 집계, JDBC 출력 |
| `scenario.py` | 합성 외부 로그, 별도 배치 기준 |
| `examples/*.jsonl` | 직접 전송 가능한 로그 파일 |
| `lab.py` | 시작·전송·조회·통합 검증·강제 종료·복구 |
| `schema.sql` | 리텐션 마트, 퍼센트 view, 감사 기록 |
| `tests/` | Python 배치 기준 경계 검사 |
| `results/latest/` | 마지막 실행 결과·로그, Git 제외 |

## 실험 범위

- 단일 Kafka 파티션·병렬도 1·로컬 체크포인트 볼륨이다. 처리량·다중 파티션·재분배·HA는 미검증이다.
- 자동 체크포인트 간격 1시간은 검증 중 재처리 구간을 제어하기 위한 값이며,
  드라이버가 체크포인트를 명시적으로 요청한다.
- JDBC는 at-least-once다. 상태 복구 후 재처리와 절댓값 UPSERT의 최종 정합성을 대조한다.
  DB 포함 원자적 exactly-once나 복구 중 순간 조회 일관성을 보장하지 않는다.
- 과거 코호트를 자동 마감하지 않으며 상태 TTL도 설정하지 않는다. 제한된 실험 입력을 위한 선택이다.
  장기 상시 운영에는 보존 기간, 과거 보정·배치 대조, 상태 크기와 정리 정책이 필요하다.
- 잘못된 JSON·누락된 ID·오프셋 없는 시각은 fail-fast한다. DLQ·스키마 진화는 범위 밖이다.
- 숫자는 ‘현재까지 관측한 로그 기준 진행 중인 D1’이다. 설치 유실·지연이 없다는 사실을 증명하지 않는다.
- 코드와 최초 실행은 Codex가 준비했다. 사용자 직접 수정·설명 확인, 실무 경력·성능 검증과 구분한다.

고정 버전: Flink 1.20.4 / Java 17, Kafka connector 3.4.0-1.20,
JDBC compatibility connector 3.3.0-1.20, Kafka 3.9.1, PostgreSQL 16.

참고: [Flink keyed state](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/state/),
[continuous queries](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/concepts/dynamic_tables/),
[checkpointing](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/checkpointing/).
