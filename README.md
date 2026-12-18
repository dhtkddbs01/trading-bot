# trading-bot

홈서버(미니PC)에서 상시 구동할 **국내 주식(KRX) 자동매매 봇**입니다.
돈이 걸리는 주문 기능은 마지막에 붙이고, **실시간 체결 데이터를 받아 쌓는 수집 파이프라인부터** 단계적으로 만들고 있습니다.

> 🚧 **진행 중** — 미니PC 의 쿠버네티스(k8s)가 평일 장중 체결을 자동으로 Kafka 에 쌓습니다. Spark 로는 bronze(원본) → silver(체결) → gold(1분봉)까지 만들었는데, silver · gold 검증은 시험 경로에서만 했습니다. 다음은 장 마감 후 배치를 Airflow 로 묶는 8단계입니다. 실전 주문 기능은 아직 없습니다.

## 아키텍처

![트레이딩 봇 파이프라인 설계](docs/architecture.png)

그림은 2026-10 설계안이라 그 뒤 바뀐 게 빠져 있습니다. 서버는 Docker Compose 대신 쿠버네티스(k8s)로, 틱 저장소는 Garage(S3 호환)로 바꿨습니다. 지금 구성은 아래 서버 구성과 데이터 레이크 표에 있습니다.

| 레인 | 하는 일 | 상태 |
|---|---|---|
| ① 실시간 매매 | 토스 WebSocket 체결 → 전략 엔진 → 주문 전 검증 → 주문 실행. 체결 · 잔고는 토스로만 재확인 | 수신 · 구독 ✅ / 엔진 · 주문 미착수 |
| ② LLM 보조 | 뉴스 · 시장 국면 분석을 **비동기**로 미리 계산해 엔진에는 컨텍스트로만 전달 | 설계 |
| ③ 틱 적재 · 학습 | 체결틱 → Kafka → Spark → Parquet(bronze · silver · gold, 저장소 Garage). 장 마감 후 배치는 Airflow 가 묶음. ML 학습은 데스크탑(GPU), 추론은 미니PC | Kafka 적재 ✅ · bronze ✅ · silver · gold(1분봉) 시험 검증 ✅ / Airflow 미착수 |
| ④ 운영 · 모니터링 | Prometheus · Grafana · 헬스체크 알림 | 설계 |
| ⑤ 배포 | GitHub Actions → GHCR → 서버 k8s | 지금은 서버에서 이미지를 직접 빌드 · `kubectl apply` / 자동화 예정 |

`(미정)` · `(검토)` · `(선택)` 표시는 아직 결정하지 않은 부분입니다.

### 서버 구성 (k8s)

11-04 에 Kafka · 수신기 · 저장소 · Spark · Airflow 를 모두 서버(미니PC)의 쿠버네티스로 올리기로 정했습니다. docker compose 로 돌던 Kafka · 수신기를 먼저 옮겼습니다. Spark 는 데스크탑 compose 에서 Standalone 클러스터로 연습해 본 뒤 쿠버네티스 모드로 넘어왔습니다. 리소스는 모두 네임스페이스 `trading-bot` 에 있습니다.

| 구성 | 쿠버네티스 리소스 | 내용 |
|---|---|---|
| Kafka 4.3.1 | StatefulSet `kafka`(KRaft 1대) · 헤드리스 Service | 토픽 `ticks.raw`(파티션 6 · key 종목코드 · 보관 무기한) · PVC 30Gi |
| 수신기 | CronJob `data-receiver` | 평일 08:55 시작 · 7시간 뒤 종료 · 토큰 캐시 · fallback 은 PVC 1Gi |
| Garage v2.6.0 | StatefulSet `garage` · 헤드리스 Service | S3 호환 저장소 1대 · 버킷 `trading-lake` · PVC 50Gi |
| Spark 4.3.0 | 쿠버네티스 모드(드라이버 · 실행기 파드) | 이미지 `trading-bot-spark`(Kafka · S3 jar + `jobs/`) · ServiceAccount `spark` + Role(`trading-bot` 칸 안에서만) |

### 데이터 레이크 (`s3a://trading-lake`)

| 층 | 경로 | 만드는 작업 | 컬럼 |
|---|---|---|---|
| bronze | `bronze/ticks/date=YYYY-MM-DD/` | `bronze.py` · Kafka 를 `availableNow` 스트림으로 읽어 지난번 이후 쌓인 것만 붙임 (읽은 위치는 `checkpoints/bronze_ticks/`) | `code` · `raw`(원본 JSON) · `partition` · `offset` · `kafka_ts` |
| silver | `silver/ticks/date=…/` | `silver.py <날짜>` · 원본 JSON 파싱 | `code` · `ts` · `price` · `volume` · `currency` · `partition` · `offset` |
| gold | `gold/bars_1m/date=…/` | `gold.py <날짜>` · 1분봉 | `code` · `minute` · `session` · `open` · `high` · `low` · `close` · `volume` · `trades` · `vwap` |

silver · gold 는 날짜 하나를 받아 **그 날짜 폴더만 덮어씁니다.** 같은 날짜를 몇 번 다시 돌려도 결과가 같아서(멱등) 그대로 backfill 에 쓸 수 있습니다. 쓰기 전에 검사해서 틀리면 쓰지 않고 멈춥니다. silver 는 0건 · 파싱 실패 · 체결 날짜 불일치가 있으면, gold 는 봉의 체결 수 · 거래량 합이 silver 와 다르거나 시가 · 종가가 저가~고가 밖이면 실패로 끝납니다.

- 봉의 시가 · 종가는 `(ts, offset)` 순서로 고릅니다. ts 만으로는 같은 종목 · 같은 ms 에 체결이 여러 건(최대 151건)이라 순서를 못 정합니다. offset 만 쓰면 도착 순서와 체결 순서가 다른 행에서 틀립니다.
- 장 구분(`session`)은 `pre_market`(~08:59) · `regular`(09:00~15:19) · `closing_auction`(15:20~15:39) · `after_hours`(15:40~) 네 가지입니다.
- 시험할 때는 작업의 마지막 인자로 `s3a://trading-lake/test` 를 줘서 같은 구조로 그 아래에 씁니다. 이때도 silver 는 bronze 를 진짜 경로에서 읽기만 합니다.

## 설계 원칙

- **시세 · 주문 · 계좌는 토스증권 하나로.** 시세와 주문을 서로 다른 증권사에서 받으면 체결가 괴리, 종목코드 매핑 같은 문제가 생깁니다. 토스 공식 문서에는 모의투자 언급이 없어서, 주문 로직 검증만 **한국투자증권 모의투자**로 합니다.
- **주문 판단 경로에는 LLM · Kafka · Spark · Airflow 를 넣지 않습니다.** LLM 응답은 초 단위로 느리고, Kafka 나 배치 도구의 장애가 매매를 멈추게 하면 안 됩니다. 전략 엔진은 WebSocket 으로 받은 틱을 메모리에서 바로 계산하고, Kafka 는 틱 적재 · 재처리(replay)용 버퍼로만 씁니다.
- **원본부터 남깁니다.** 받은 체결 메시지는 파싱하기 전 원본을 그대로 bronze 에 보존합니다. 파싱 로직이 틀리면 코드를 고친 뒤 Airflow backfill 로 과거 날짜의 silver · gold 를 원본에서 다시 만듭니다. 틱 단위 과거 데이터는 나중에 다시 받을 수 없어 일찍 쌓을수록 자산이 됩니다.
- **한 대로 시작하고, 확장 경로는 열어 둡니다.** 소수 종목 체결틱은 1년에 수십 GB 수준(2종목 실측 하루 44~68만 건 · Kafka 디스크 약 120MB → 1년 약 30GB)이라 미니PC 한 대로 충분합니다. 대신 Kafka 메시지 key 를 종목코드로 나누고 저장은 Parquet 으로 해서, 종목이 늘면 consumer 와 Spark 작업만 늘리면 되게 합니다.
- **토큰은 저장해서 재사용합니다.** 토스는 클라이언트당 유효한 토큰이 1개뿐이라(새로 발급하면 이전 토큰은 무효), 실행할 때마다 발급하면 다른 프로세스의 연결이 끊깁니다.
- **조용히 틀리지 않습니다.** 모든 요청에 `timeout` 과 응답 상태 확인을 넣고, 필수 설정값이 없으면 그 자리에서 에러를 냅니다. Spark 작업도 건수 · 파싱 실패 · 봉 합계를 검사해서 틀리면 쓰지 않고 멈춥니다.

## 진행 상황

| 단계 | 내용 | 상태 |
|---|---|---|
| 1 | 개발 환경 — venv · `.env` 분리 · 키 커밋 차단 | ✅ |
| 2 | 토스 토큰 발급(캐시) → REST 현재가 조회 | ✅ |
| 3 | WebSocket 실시간 체결 구독 — 10-08 장중 2종목 43.6만 건 수신, 끊김 없음 | ✅ |
| 4 | Kafka 적재 — 수신기가 종목코드를 key 로 produce, 전송 실패 시 로컬 파일로 보존 (10-29 · 30 실측: 하루 49~68만 건, 수신 = 적재 일치, 유실 0) | ✅ |
| 5 | Spark bronze — Kafka 메시지를 원본 그대로 Parquet 저장 (체크포인트 · 날짜 파티션) | ✅ 데스크탑 compose 에서 Standalone 클러스터(마스터 · 워커 2)로 연습 → 서버 k8s 에서 쿠버네티스 모드 + Garage(S3)로 진짜 버킷에 적재 |
| 6 | 서버 상시 수집 (수신기 · Kafka · bronze) | 🔄 수신기(CronJob) · Kafka 를 k8s 로 옮겨 평일 장중 자동 수집 ✅ · bronze 는 아직 손으로 실행 → 8단계에서 자동화 |
| 7 | Spark silver · gold — 파싱한 체결 → 1분봉 · 학습용 피처 | 🔄 silver ✅ · gold 1분봉(OHLCV · vwap · 장 구분) ✅ — 시험 경로 검증(silver 15일치 8,134,409건 = bronze 건수 · 다시 돌려도 같음 · 다른 날짜 보존) · 학습용 피처 남음 |
| 8 | Airflow DAG — 휴장일 확인 → bronze → silver → gold → 품질 검사, 과거 날짜 backfill | ⏳ 다음 차례 · Spark 작업 실행 설정(Garage 주소 · 키 · 체크포인트 매니저)부터 저장소에 넣을 예정 |
| 이후 | 전략 엔진 → 모의 주문 검증 → 실주문(소액) → 모니터링 | ⏳ |

## 기술 스택

| 구분 | 사용 중 | 계획 · 검토 |
|---|---|---|
| 언어 · 라이브러리 | Python 3.12 · requests · websockets · python-dotenv · confluent-kafka · PySpark | — |
| 데이터 | Kafka 4.3.1 (KRaft) · Spark 4.3.0 (쿠버네티스 모드 · Structured Streaming · 배치) · Garage v2.6.0 (S3 호환) · Parquet (bronze · silver · gold) | DuckDB + dbt(검토) |
| 오케스트레이션 | 쿠버네티스 CronJob (수신기) | Airflow (장 마감 후 배치 DAG) |
| 인프라 | Kubernetes (미니PC 1대) · Docker (이미지 빌드 · 데스크탑 로컬 개발) | GitHub Actions · GHCR · Prometheus · Grafana |
| 외부 API | 토스증권 Open API (REST · WebSocket) | 한국투자증권 Open API (모의투자) |

## 구조

```
trading-bot/
├── src/
│   └── exchange/
│       ├── toss.py          # 토큰 발급(24시간 캐시 · 401 이면 1회 재발급) · 현재가 조회
│       └── web_socket.py    # 실시간 체결 구독 · 60초마다 PING · 끊기면 재연결 · Kafka(ticks.raw)로 produce, 실패 시 data/fallback/
├── jobs/                    # Spark 작업 — Spark 이미지의 /opt/spark/jobs/ 로 들어감
│   ├── bronze.py            # Kafka(ticks.raw) → bronze Parquet (availableNow 스트림 · 체크포인트)
│   ├── silver.py            # bronze 원본 JSON → 체결 표 (날짜 하나 · 그 날짜 폴더 덮어쓰기)
│   ├── gold.py              # silver 체결 → 1분봉 (날짜 하나 · 그 날짜 폴더 덮어쓰기)
│   └── kafka_count.py       # Kafka 연결 시험 — 데스크탑 Standalone 클러스터 때 것
├── k8s/                     # 서버 k8s 매니페스트 (네임스페이스 trading-bot)
│   ├── namespace.yaml
│   ├── kafka.yaml           # Kafka 1대 — 헤드리스 Service + StatefulSet(KRaft) · PVC 30Gi
│   ├── receiver.yaml        # 수신기 — PVC 1Gi + CronJob(평일 08:55 · 7시간)
│   ├── garage.yaml          # Garage 1대 — ConfigMap + 헤드리스 Service + StatefulSet · PVC 50Gi
│   └── spark-rbac.yaml      # Spark 쿠버네티스 모드 권한 — ServiceAccount spark + Role + RoleBinding
├── Dockerfile               # 수신기 이미지 (python:3.12-slim)
├── spark.Dockerfile         # Spark 이미지 (공식 4.3.0 + Kafka · S3 jar + jobs/)
├── docker-compose.yml       # 데스크탑 로컬 개발 — Kafka · 수신기 (+ 예전 Standalone Spark, 정리 예정)
├── docs/architecture.png    # 파이프라인 설계도
├── .env.example             # 필요한 키 이름 (값 없음)
└── requirements.txt
```

## 실행

### 데스크탑(로컬 개발)

```powershell
# 1) 가상환경 + 라이브러리  (Linux/macOS 는 source .venv/bin/activate)
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

# 2) 키 설정 — .env.example 을 복사해 값을 채운다 (.env 는 git 에서 제외)
Copy-Item .env.example .env
#    토스증권 WTS > 설정 > Open API 에서 client_id · client_secret 발급,
#    실행하는 PC 의 공인 IP 를 '허용 IP' 로 등록해야 호출된다

# 3) 현재가 조회
python -m src.exchange.toss 005930 000660

# 4) 로컬 Kafka — docker compose 로 띄우고, 처음 한 번만 토픽을 만든다
docker compose up -d kafka
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 `
  --create --topic ticks.raw --partitions 6 --replication-factor 1

# 5) 실시간 체결 구독 → Kafka(ticks.raw) 로 보냄 — 장중에 체결이 들어온다 (Ctrl+C 로 종료)
#    Kafka 로 못 보낸 원본은 data/fallback/ticks_날짜.jsonl 에 남는다
python -m src.exchange.web_socket 005930 000660

# 6) Kafka 에 쌓인 메시지 보기
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 `
  --topic ticks.raw --from-beginning --property print.key=true
```

`src` 안의 모듈끼리 불러오기 때문에 파일 경로가 아니라 **repo 루트에서 `python -m`** 으로 실행합니다.

compose 의 `spark-master` · `spark-worker-1` · `spark-worker-2` 는 5단계 초기에 데스크탑에서 Standalone 클러스터를 연습할 때 쓰던 것입니다(`jobs/kafka_count.py` 도 그때 만든 것). 지금 Spark 는 서버 k8s 에서 쿠버네티스 모드로 돌기 때문에 이 서비스들은 정리할 예정입니다.

### 서버(미니PC, k8s)

데스크탑을 켜 두지 않아도 되게 서버에서 Kafka · Garage 는 상시, 수신기는 평일 장 시간에만 돕니다. 수신기는 Kafka 에 `kafka-0.kafka.trading-bot.svc.cluster.local:9092` 로 붙습니다. 토스 WebSocket 이 끊기면 5초부터 최대 60초 간격으로 다시 연결합니다.

```bash
# 처음 한 번
kubectl apply -f k8s/namespace.yaml
#   Secret toss-env(토스 키) · garage(rpc-secret · admin-token) 는 저장소에 두지 않고 kubectl 로 서버에서만 만든다
kubectl apply -f k8s/kafka.yaml
kubectl -n trading-bot exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic ticks.raw --partitions 6 --replication-factor 1 \
  --config retention.ms=-1          # bronze 가 매일 자동으로 돌기 전까지는 원본을 지우지 않는다
kubectl apply -f k8s/garage.yaml
kubectl apply -f k8s/spark-rbac.yaml
kubectl apply -f k8s/receiver.yaml  # 이미지 trading-bot-receiver:<날짜> 가 서버에 있어야 한다

# 이미지 (서버, 저장소 루트에서) — 코드를 고치면 새 태그로 다시 빌드하고 매니페스트 · 실행 명령의 태그도 바꾼다
sudo docker build -t trading-bot-receiver:<날짜> .
sudo docker build -f spark.Dockerfile -t trading-bot-spark:<날짜> .

# 확인
kubectl -n trading-bot get pods,cronjob,jobs,pvc
kubectl -n trading-bot logs job/<잡 이름> --tail 20
```

**Spark 작업은 아직 손으로 돌립니다.** `bronze` → `silver <날짜>` → `gold <날짜>` 순서입니다. 셋 다 쿠버네티스 모드 `spark-submit` 에 이미지 `trading-bot-spark` 와 `local:///opt/spark/jobs/<파일>.py` 를 넘기고 마지막 인자로 저장 위치 앞부분(시험이면 `s3a://trading-lake/test`)을 줍니다. Garage 주소 · 키 · S3 체크포인트 매니저(`AbortableStreamBasedCheckpointFileManager`) 같은 실행 설정은 지금 `--conf` 로 직접 넘기는데, 8단계를 준비하면서 저장소에 넣을 예정입니다.

⚠️ 수신기가 도는 동안(평일 08:55~15:55) 데스크탑에서 토스 API 를 부르면 토큰이 새로 발급돼 서버 쪽 토큰이 무효가 됩니다(클라이언트당 토큰 1개). 서버는 401 을 받으면 토큰을 새로 받아 다시 붙지만, 그 순간 데스크탑 토큰이 무효가 됩니다.

## 보안

- 키는 `.env` 에만 두고 git 에 올리지 않습니다(`.gitignore`). `.env.example` 에는 키 이름만 있습니다.
- 서버의 비밀값(토스 키 · Garage 토큰)은 쿠버네티스 Secret 으로 서버에서만 만듭니다. 매니페스트에는 Secret 이름만 적습니다.
- 로컬 pre-commit 훅으로 키 값이 들어간 변경은 커밋되지 않게 막습니다.
- 토스 API 는 등록한 허용 IP 에서만 호출됩니다.
- Kafka · Garage 는 클러스터 안 주소(헤드리스 Service)로만 열려 있습니다. 서버의 쿠버네티스 API(6443)는 방화벽(ufw)에서 데스크탑 IP 만 받습니다.

## 주의

개인 학습 · 포트폴리오용 저장소입니다. 투자 권유가 아니며, 이 코드를 사용해 생긴 손실의 책임은 사용자에게 있습니다.

## License

MIT
