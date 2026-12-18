"""bronze → silver(체결 표) — 착수 7단계.

날짜 하나를 받아 그 날짜 bronze 원본(raw JSON)을 파싱해 체결 표로 저장한다.
배치(spark.read) — 같은 날짜를 다시 돌리면 그 날짜 폴더만 새로 덮어쓴다(멱등 · backfill).

실행: … silver.py <날짜 YYYY-MM-DD> [저장 위치 앞부분]
  진짜  … silver.py 2026-12-07                          → s3a://trading-lake/silver/ticks
  시험  … silver.py 2026-12-07 s3a://trading-lake/test  → s3a://trading-lake/test/silver/ticks
  개발  … /tmp/silver.py 2026-12-07 s3a://trading-lake/test   (silver-dev 파드 · --master local[2])
읽는 곳(bronze)은 늘 진짜 경로 — 읽기만 한다.
"""
import sys
from datetime import date	# 날짜 글자 → 파이썬 날짜(형식 검사 겸)

from pyspark.sql import SparkSession, functions as F

BRONZE = "s3a://trading-lake/bronze/ticks" # 읽는 곳

RAW_SCHEMA = (
	"type STRING, topic STRING, "
	"data STRUCT<price : STRING, volume: STRING, timestamp: STRING, currency: STRING>"
)
# price(가격)이 문자열로 들어와서 아래서 변환

def main() -> None:
	# 1) 실행 인자 - main안에서 해야 다른 파일이 import할 때 sys.exit이 안됨
	if len(sys.argv) < 2:
		sys.exit("사용법 : silver.py <날짜 YYYY-MM-DD> [저장 위치 앞부분]")
	day = sys.argv[1]			# 처리할 날짜 (airflow의 {{ds}})
	day_date = date.fromisoformat(day) 	# 형식이 틀리면 여기서 ValueError로 멈춤
	root = sys.argv[2] if len(sys.argv) > 2 else "s3a://trading-lake"
	output = f"{root}/silver/ticks"

	# 2) 세션
	spark = (
		SparkSession.builder
		.appName("silver-ticks")
		.config("spark.sql.session.timeZone", "Asia/Seoul")
		# 시각 > 날짜(to_date)와 시각 표시를 KST
		.getOrCreate()
	)
	print(f"DATE={day} BRONZE={BRONZE} OUTPUT={output} "
	      f"TZ={spark.conf.get('spark.sql.session.timeZone')}")

	# 3) bronze 읽기 - 그 날짜 폴더만
	# date는 폴더 이름이라 where로 거르면 그 파일 폴더만 읽음
	# F.lit(day_date) = 파이썬 날짜를 spark 날짜 값으로 > date 칸(날짜)과 타입이 같아 바로 비교
	bronze = spark.read.parquet(BRONZE).where(F.col("date") == F.lit(day_date))

	# 4) raw 파싱 (이름,타입 붙히기)
	parsed = bronze.select(
		"code", "partition", "offset",
		F.from_json("raw", RAW_SCHEMA).alias("j"),
		# 못 푸는 json이면 j가 null
		)
	silver = parsed.select(
		"code",								# 종목코드
		F.try_to_timestamp("j.data.timestamp").alias("ts"),		# 체결시각
		F.col("j.data.price").try_cast("long").alias("price"),		# 가격
		F.col("j.data.volume").try_cast("long").alias("volume"),	# 체결 수량
		F.col("j.data.currency").alias("currency"),			# krw
		"partition",							# kafka 파티션
		"offset",							# 같은 시각 체결 순서
		).withColumn("date", F.to_date("ts"))
	# date = 체결 시각 기준 날짜 > 폴더 나눌때 씀

	# 5) 검사 한 번 훑으면서 세 숫자를 같이 셈
	stats = silver.agg(
		F.count("*").alias("total"),
		F.count_if(F.col("ts").isNull() | F.col("price").isNull() | F.col("volume").isNull()).alias("bad"),
		# | = 또는. 셋 중 하나라도 null 이면 파싱 실패
		F.count_if(F.col("date") != F.lit(day_date)).alias("mismatch"),
		# 체결 날짜가 처리 날짜와 다른 행 -> 있으면 dynamic이 남의 날짜 폴더를 덮어씀
		).first() #  결과 한 줄을 파이썬으로 가져옴
	total, bad, mismatch = stats["total"], stats["bad"], stats["mismatch"]
	print(f"total={total} bad={bad} mismatch={mismatch}")

	if total == 0:
		# 0건이면 실패하도록 (휴장일)
		raise ValueError(f"{day}: bronze 에 이 날짜 데이터가 없음 — 휴장일인지, bronze 를 먼저 돌렸는지 확인")
	if bad or mismatch:
		# 파싱 실패하면 멈춤
		raise ValueError(f"{day}: 파싱 실패 {bad}건 · 날짜 불일치 {mismatch}건 — 쓰지 않고 멈춤")

	# 6) 쓰기 date 별 폴더, 그날짜 폴더만 덮어쓰기
	# 같은 날짜를 다시 돌리면 갈아 끼움
	# date 칸은 폴더 이름(date=...)이 대신하니 빼고, 그 날짜 폴더 경로에 바로 덮어씀
	# (S3 에선 magic 커미터가 partitionOverwriteMode=dynamic 을 지원 안 함 — 12-13 Garage 시험)
	silver.drop("date").write.mode("overwrite").parquet(f"{output}/date={day}")
	print(f"OK {day}: {total}건 → {output}/date={day}")

	spark.stop() # 종료

if __name__ == "__main__":
	main()

