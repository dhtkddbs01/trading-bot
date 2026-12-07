"""Kafka(ticks.raw) → bronze Parquet — 착수 5단계.

받은 원본을 파싱하지 않고 그대로 날짜별로 저장한다. 어디까지 읽었는지(offset)는 체크포인트에 남아서,
다시 돌리면 그 다음 메시지부터 읽는다. availableNow — 지금까지 쌓인 것만 읽고 끝난다.

실행: 쿠버네티스 모드 spark-submit(이미지 trading-bot-spark) — 끝 인자 = 저장 위치 앞부분(ROOT)
  진짜  … local:///opt/spark/jobs/bronze.py                          → s3a://trading-lake
  시험  … local:///opt/spark/jobs/bronze.py s3a://trading-lake/test
  개발  … /tmp/bronze.py file:///tmp/test                             (시험 파드 · --master local[2])
Garage 주소 · 키 · 체크포인트 매니저는 실행문 --conf 로 넘긴다(환경마다 다름).
Kafka 연결 모듈은 이미지 /opt/spark/jars 에 들어 있다.
"""
import sys  # 실행 인자(sys.argv)를 읽으려고 — 저장 위치를 실행할 때 바꾸기 위함

from pyspark.sql import SparkSession, functions as F
# SparkSession = Spark 를 쓰는 입구(세션)
# functions = 컬럼을 다루는 함수 모음(col · to_date …) → F 로 줄여 씀

# ── 상수: 실행 중 안 바뀌는 값. 이름을 대문자로 쓰는 건 "상수"라는 파이썬 관례 ──

KAFKA_BOOTSTRAP = "kafka-0.kafka.trading-bot.svc.cluster.local:9092"
# Kafka 에 처음 접속할 주소(bootstrap) — 여기 붙어서 토픽 · 파티션 정보를 받아 온다
# <파드 kafka-0>.<서비스 kafka>.<네임스페이스 trading-bot>.svc.cluster.local:<포트>
# = 쿠버네티스 안에서만 통하는 이름(PC 에서는 안 보임)

TOPIC = "ticks.raw"  # 읽을 토픽 — 수신기가 체결 원본을 넣는 곳

ROOT = sys.argv[1] if len(sys.argv) > 1 else "s3a://trading-lake"
# 저장 위치 앞부분. sys.argv[0] = 이 파일 경로, sys.argv[1] = 그 뒤 첫 번째 인자
# 인자가 있으면 그 값(시험 s3a://trading-lake/test · 개발 file:///tmp/test), 없으면 진짜 버킷

OUTPUT = f"{ROOT}/bronze/ticks"
# 결과 Parquet 폴더 — f-문자열로 ROOT 뒤에 경로를 붙임

CHECKPOINT = f"{ROOT}/checkpoints/bronze_ticks"
# 체크포인트 폴더 = 어디까지 읽었는지(offset) 기록. 지우면 처음부터 다시 읽음
# ROOT 를 같이 쓰므로 시험 체크포인트와 진짜 체크포인트가 섞이지 않음

STARTING_OFFSETS = "earliest"
# 첫 실행(체크포인트가 없을 때) 어디서부터 읽을지. earliest = 남아 있는 가장 오래된 메시지부터
# 스트림 기본값은 "latest"(지금 이후 것만)라 안 적으면 쌓인 데이터를 건너뜀
# 체크포인트가 생긴 뒤에는 이 값은 무시되고 체크포인트를 따름


def main() -> None:  # 작업 전체. "-> None" = 돌려주는 값이 없다는 타입 힌트
    # 1) 세션 만들기 — 괄호로 감싸면 줄을 나눠서 .메서드() 를 이어 쓸 수 있다
    spark = (
        SparkSession.builder  # 설정을 모으는 빌더(주문서)
        .appName("bronze-ticks")  # 작업 이름 — Spark UI · 로그에 보임
        .config("spark.sql.session.timeZone", "Asia/Seoul")
        # 세션 시간대 — 시각 → 날짜(to_date) 변환과 시각 표시의 기준
        # 안 넣으면 컨테이너 시간대(UTC)라 KST 00~09시 데이터가 전날 날짜로 잘림
        .getOrCreate()  # 세션이 이미 있으면 그걸 쓰고, 없으면 새로 만듦(주문 확정)
    )

    print(f"ROOT={ROOT} OUTPUT={OUTPUT} CHECKPOINT={CHECKPOINT} "
          f"TZ={spark.conf.get('spark.sql.session.timeZone')}")
    # 확인용 출력 — 드라이버 로그에 경로 · 시간대가 찍힘
    # spark.conf.get = 지금 세션의 설정값 읽기(위 config 가 먹었는지 확인)

    # 2) Kafka 를 스트림으로 읽기
    #    여기서는 "무엇을 읽을지" 정의만 한다. 실제로 읽기 시작하는 건 아래 start() 때
    source = (
        spark.readStream  # 스트림(계속 들어오는 데이터)으로 읽기. 한 번만 읽는 배치는 spark.read
        .format("kafka")  # Kafka 소스 — 이미지에 넣은 spark-sql-kafka jar 가 처리
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        # "kafka." 로 시작하는 옵션은 Kafka 클라이언트 설정으로 그대로 넘어감
        .option("subscribe", TOPIC)  # 구독할 토픽(쉼표로 여러 개도 가능)
        .option("startingOffsets", STARTING_OFFSETS)  # 첫 실행 시작 위치(위 상수)
        .load()  # 정의 끝 → 스트리밍 DataFrame
        # 이때 컬럼 7개: key · value(둘 다 바이트) · topic · partition · offset · timestamp · timestampType
    )

    # 3) 남길 6컬럼 고르기 — 원본(value)은 파싱하지 않는다
    #    (파싱은 silver 에서. 파싱이 틀려도 원본이 남아 있으면 다시 만들 수 있다)
    bronze = source.select(
        F.col("key").cast("string").alias("code"),
        # key(바이트) → 문자열 → 이름을 code 로. 수신기가 key 에 종목코드(005930 등)를 넣음
        F.col("value").cast("string").alias("raw"),
        # value(바이트) → 문자열 = 체결 원본 JSON 그대로 → 이름 raw
        "partition",
        # 이름만 쓰면 그대로 가져옴 — Kafka 파티션 번호
        "offset",
        # 파티션 안 순번. partition + offset = 메시지 하나를 유일하게 가리킴(중복 확인 · 추적용)
        F.col("timestamp").alias("kafka_ts"),
        # Kafka 메시지 시각(수신기가 보낸 시각). 실제 체결 시각은 raw 안 data.timestamp
        F.to_date("timestamp").alias("date"),
        # 시각 → 날짜(YYYY-MM-DD). 위 세션 시간대(KST) 기준으로 자름 → 아래 폴더 나누기에 씀
    )

    # 4) Parquet 으로 쓰기
    query = (
        bronze.writeStream  # 스트림으로 쓰기
        .format("parquet")
        # 파일 싱크(컬럼형 파일). 파일 싱크는 append(새 행 추가)만 지원 → outputMode 는 생략(기본 append)
        .option("path", OUTPUT)  # 결과 폴더
        .option("checkpointLocation", CHECKPOINT)
        # 진행 기록 폴더(offsets · commits …). 다시 돌리면 여기 적힌 다음 offset 부터 읽음
        .partitionBy("date")
        # date 값마다 하위 폴더 date=2026-12-07/ 로 나눔. date 는 파일 안이 아니라 폴더 이름에 들어감
        .trigger(availableNow=True)
        # 지금까지 쌓인 것만 (여러 번 나눠서라도) 다 처리하고 스스로 멈춤 → 하루 한 번 배치처럼 돌리기 좋음
        .start()
        # 여기서 실제 실행 시작 → StreamingQuery(돌고 있는 쿼리를 잡는 손잡이)를 돌려줌
    )

    # 5) 끝날 때까지 기다리기
    #    start() 는 뒤에서(백그라운드로) 돌기 때문에, 안 기다리면 바로 아래 stop() 으로 끊긴다
    query.awaitTermination()
    spark.stop()  # 세션 종료 · 자원 반납(쿠버네티스 모드면 실행기 파드도 정리됨)


if __name__ == "__main__":  # 이 파일을 직접 실행할 때만(spark-submit 포함) main() 실행. 다른 파일이 import 하면 안 돎
    main()
