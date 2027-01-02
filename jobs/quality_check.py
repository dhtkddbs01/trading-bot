"""하루치 데이터가 다 들어왔는지 검사 — 착수 8단계.

silver · gold 는 파싱 실패 · 합계 불일치를 스스로 검사한다. 여기서는 "빠진 시간 · 빠진 종목"을 본다.
읽기만 한다. 기준에 못 미치면 ValueError → Airflow 태스크 실패(앞에서 저장한 데이터는 그대로).

실행: … quality_check.py <날짜 YYYY-MM-DD> [저장 위치 앞부분]
"""
import sys
from datetime import date

from pyspark.sql import SparkSession, functions as F

BRONZE = "s3a://trading-lake/bronze/ticks"	# silver.py 와 같이 늘 진짜 경로
CODES = ("005930", "000660")			# 수집하는 종목 — 종목을 늘리면 여기도 고침
REGULAR_BARS = 380				# 정규장 09:00~15:19 의 1분봉 수(종목당)
# 개장 시각이 바뀌는 날(새해 첫 거래일 · 수능일)은 정상이어도 380 보다 적어 실패함 → 직접 확인


def main() -> None:
	# 1) 실행 인자
	if len(sys.argv) < 2:
		sys.exit("사용법 : quality_check.py <날짜 YYYY-MM-DD> [저장 위치 앞부분]")
	day = sys.argv[1]			# 검사할 날짜 (airflow의 {{ds}})
	day_date = date.fromisoformat(day)	# 형식이 틀리면 여기서 ValueError로 멈춤
	root = sys.argv[2] if len(sys.argv) > 2 else "s3a://trading-lake"

	# 2) 세션
	spark = (
		SparkSession.builder
		.appName("quality-check")
		.config("spark.sql.session.timeZone", "Asia/Seoul")
		.getOrCreate()
	)

	# 3) 건수 - silver 를 만든 뒤 bronze 가 더 들어왔거나, silver 가 덜 써졌으면 달라짐
	n_bronze = spark.read.parquet(BRONZE).where(F.col("date") == F.lit(day_date)).count()
	n_silver = spark.read.parquet(f"{root}/silver/ticks/date={day}").count()

	# 4) 종목별 정규장 봉 수 → {"005930": 380, "000660": 380}
	rows = (
		spark.read.parquet(f"{root}/gold/bars_1m/date={day}")
		.where(F.col("session") == "regular")
		.groupBy("code").count()
		.collect()
	)
	regular = {r["code"]: r["count"] for r in rows}
	print(f"bronze={n_bronze} silver={n_silver} regular={regular}")

	# 5) 검사 - 걸린 것을 모두 모아서 한 번에 알림
	problems = []
	if n_bronze != n_silver:
		problems.append(f"건수 다름 bronze {n_bronze} / silver {n_silver}")
	for code in CODES:
		# regular 가 아니라 CODES 로 돌아야 통째로 빠진 종목(groupBy 결과에 없음)도 0개로 잡힘
		n_bars = regular.get(code, 0)
		if n_bars != REGULAR_BARS:
			problems.append(f"{code} 정규장 봉 {n_bars}/{REGULAR_BARS}개")

	# 6) 결과
	if problems:
		raise ValueError(f"{day}: 품질 검사 실패 — {' · '.join(problems)}")
	print(f"OK {day}: 체결 {n_silver}건 · 종목 {len(CODES)}개 · 정규장 봉 {REGULAR_BARS}개씩")

	spark.stop()	# 종료


if __name__ == "__main__":
	main()
