"""하루치 데이터가 다 들어왔는지 검사 — 착수 8단계.

silver · gold 는 파싱 실패 · 합계 불일치를 스스로 검사한다. 여기서는 "빠진 시간 · 빠진 종목"을 본다.
읽기만 한다. 기준에 못 미치면 ValueError → Airflow 태스크 실패(앞에서 저장한 데이터는 그대로).

빠진 시간은 정규장에서 체결이 60초 이상 비었는지로 본다. 정상인 날은 20초도 빈 적이 없다(10-29 ~ 12-30 수집분).
단, 서킷브레이커는 시장이 멈춘 것이라 통과시킨다.

실행: … quality_check.py <날짜 YYYY-MM-DD> [저장 위치 앞부분] [개장 시각 HH:MM]
"""
import sys
from datetime import date

from pyspark.sql import SparkSession, Window, functions as F

BRONZE = "s3a://trading-lake/bronze/ticks"	# silver.py 와 같이 늘 진짜 경로
CODES = ("005930", "000660")			# 수집하는 종목 — 종목을 늘리면 여기도 고침
REGULAR_END = "15:20"				# 이 뒤는 종가 단일가라 체결이 비는 게 정상
MAX_GAP = 60					# 체결이 이만큼(초) 비면 이상
# 서킷브레이커 = 20분 중단 + 10분 단일가 → 30분에서 몇십 초 더 빔(11-06 실측 1,805초 · 1,820초)
CB_MIN, CB_MAX = 1800, 1860
CB_START_DIFF = 5				# 시장 전체가 멈추므로 모든 종목이 거의 같은 때 멈춤(초)


def is_circuit_breaker(gap, gaps) -> bool:
	"""30분 남짓 비었고, 모든 종목이 같은 때 똑같이 멈췄으면 서킷브레이커로 본다."""
	return all(
		any(
			CB_MIN <= g["gap"] < CB_MAX
			and abs((g["prev"] - gap["prev"]).total_seconds()) <= CB_START_DIFF
			for g in gaps[code]
		)
		for code in CODES
	) and CB_MIN <= gap["gap"] < CB_MAX


def main() -> None:
	# 1) 실행 인자
	if len(sys.argv) < 2:
		sys.exit("사용법 : quality_check.py <날짜 YYYY-MM-DD> [저장 위치 앞부분] [개장 시각 HH:MM]")
	day = sys.argv[1]			# 검사할 날짜 (airflow의 {{ds}})
	day_date = date.fromisoformat(day)	# 형식이 틀리면 여기서 ValueError로 멈춤
	root = sys.argv[2] if len(sys.argv) > 2 else "s3a://trading-lake"
	open_time = sys.argv[3] if len(sys.argv) > 3 else "09:00"	# 새해 첫 거래일은 10:00 (DAG 가 달력에서 넘겨줌)

	# 2) 세션
	spark = (
		SparkSession.builder
		.appName("quality-check")
		.config("spark.sql.session.timeZone", "Asia/Seoul")
		.getOrCreate()
	)

	# 3) 건수 - silver 를 만든 뒤 bronze 가 더 들어왔거나, silver 가 덜 써졌으면 달라짐
	n_bronze = spark.read.parquet(BRONZE).where(F.col("date") == F.lit(day_date)).count()
	silver = spark.read.parquet(f"{root}/silver/ticks/date={day}")
	n_silver = silver.count()

	# 4) 종목별 정규장 첫 체결 · 마지막 체결 · 60초 이상 빈 구간
	start = F.lit(f"{day} {open_time}:00").cast("timestamp")
	end = F.lit(f"{day} {REGULAR_END}:00").cast("timestamp")
	prev = F.lag("ts").over(Window.partitionBy("code").orderBy("ts"))	# 같은 종목의 바로 앞 체결
	ticks = (
		silver.where((F.col("ts") >= start) & (F.col("ts") < end))
		.select("code", "ts", prev.alias("prev"))
		.withColumn("gap", F.col("ts").cast("double") - F.col("prev").cast("double"))	# 초
	)
	hms = lambda c: F.date_format(c, "HH:mm:ss")	# 화면용 시각은 Spark 에서 글자로 — 파이썬으로 가져오면 UTC 로 보임
	edges = {
		r["code"]: r for r in ticks.groupBy("code").agg(
			hms(F.min("ts")).alias("first"), hms(F.max("ts")).alias("last"),
			(F.min("ts").cast("double") - start.cast("double")).alias("late"),	# 개장 → 첫 체결
			(end.cast("double") - F.max("ts").cast("double")).alias("early"),	# 마지막 체결 → 15:20
		).collect()
	}
	gaps = {code: [] for code in CODES}
	found = ticks.where(F.col("gap") >= MAX_GAP).withColumn("span", F.concat_ws("~", hms("prev"), hms("ts")))
	for r in found.orderBy("ts").collect():
		gaps.setdefault(r["code"], []).append(r)
	print(f"bronze={n_bronze} silver={n_silver} 개장={open_time} 빈 구간={ {c: len(g) for c, g in gaps.items()} }")

	# 5) 검사 - 걸린 것을 모두 모아서 한 번에 알림
	problems = []
	if n_bronze != n_silver:
		problems.append(f"건수 다름 bronze {n_bronze} / silver {n_silver}")
	for code in CODES:
		# 데이터에 있는 종목이 아니라 CODES 로 돌아야 통째로 빠진 종목도 잡힘
		if code not in edges:
			problems.append(f"{code} 정규장 체결 없음")
			continue
		e = edges[code]
		if e["late"] >= MAX_GAP:
			problems.append(f"{code} 첫 체결 {e['first']}")
		if e["early"] >= MAX_GAP:
			problems.append(f"{code} 마지막 체결 {e['last']}")
		for g in gaps[code]:
			span = f"{code} {g['span']}"
			if is_circuit_breaker(g, gaps):
				print(f"참고 {day}: {span} 서킷브레이커로 보고 통과")
			else:
				problems.append(f"{span} 체결 없음")

	# 6) 결과
	if problems:
		raise ValueError(f"{day}: 품질 검사 실패 — {' · '.join(problems)}")
	print(f"OK {day}: 체결 {n_silver}건 · 종목 {len(CODES)}개 · 정규장 {open_time}~{REGULAR_END} 빠짐 없음")

	spark.stop()	# 종료


if __name__ == "__main__":
	main()
