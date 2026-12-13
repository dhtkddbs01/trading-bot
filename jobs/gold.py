"""silver → gold(1분봉) — 착수 7단계.

 날짜 하나를 받아 그 날짜 silver 체결을 1분 단위로 묶어 봉(시가 · 고가 · 저가 · 종가 · 거래량)을 만든다.
 배치 · 날짜 폴더 덮어쓰기(멱등) — silver.py 와 같은 틀.

 실행: … gold.py <날짜 YYYY-MM-DD> [저장 위치 앞부분]
"""

import sys
from datetime import date

from pyspark.sql import SparkSession, functions as F

def main() -> None:
	# 1) 실행 인자 - main안에서 해야 다른 파일이 import할 때 sys.exit이 안됨
	if len(sys.argv) < 2:
		sys.exit("사용법 : gold.py <날짜 YYYY-MM-DD> [저장 위치 앞부분]")
	day = sys.argv[1]			# 처리할 날짜 (airflow의 {{ds}})
	day_date = date.fromisoformat(day) 	# 형식이 틀리면 여기서 ValueError로 멈춤
	root = sys.argv[2] if len(sys.argv) > 2 else "s3a://trading-lake"
	silver_path = f"{root}/silver/ticks/date={day}"
	output = f"{root}/gold/bars_1m"

	# 2) 세션
	spark = (
		SparkSession.builder
		.appName("gold-bars-1m")
		.config("spark.sql.session.timeZone", "Asia/Seoul") # 분 자르기
		.getOrCreate()
		)

	# 3) silver 읽기
	ticks = spark.read.parquet(silver_path)

	# 4) 분 단위로 자르기 - minute = 봉 시작 시간
	ticks = ticks.withColumn("minute", F.date_trunc("minute", "ts"))

	# 5) 종목 (분으로 묶어 봉 만들기)
	# "첫 체결" = ts 가 가장 이른 것, ts 가 같으면 offset 이 작은 것
	# struct 는 앞 칸(ts)부터 비교하고, 같으면 다음 칸(offset)을 봄
	# ts 만으론 안 됨  : 같은 종목 · 같은 ms 체결이 333,101묶음(최대 151건)
	# offset 만으론 안 됨: 도착 순서 ≠ 체결 순서인 행 36,028건
	order = F.struct("ts", "offset")
	bars = ticks.groupBy("code", "minute").agg(
		F.min_by("price", order).alias("open"), 	# 시가
		F.max("price").alias("high"),			# 고가
		F.min("price").alias("low"),                   	# 저가
		F.max_by("price", order).alias("close"),        # 종가
		F.sum("volume").alias("volume"),		# 거래량
		F.count("*").alias("trades"),			# 체결 수
		(F.sum(F.col("price") * F.col("volume")) / F.sum("volume")).alias("vwap"),
		# 거래량 가중 평균가 = Σ(가격 × 수량) / Σ수량
		)

	# 6) 장 구분 session
	hm = F.date_format("minute", "HH:mm")
	session = (
		F.when(hm < "09:00", "pre_market")          # 지금 데이터엔 없음(가장 이른 체결 09:00:01)
        	.when(hm < "15:20", "regular")              # 정규장 09:00~15:19
	        .when(hm < "15:40", "closing_auction")      # 종가 단일가(15:30 대 종목당 1건)
	        .otherwise("after_hours")                   # 15:40~ (NXT 애프터마켓 추정)
		)
	bars = bars.select(
		"code", "minute", session.alias("session"),
		"open", "high", "low", "close", "volume", "trades", "vwap",
		)

	# 7) 검사
	src = ticks.agg(
	F.count("*").alias("n_ticks"),              # silver 체결 수
        F.sum("volume").alias("vol_ticks"),         # silver 수량 합
	).first()
	chk = bars.agg(
		F.count("*").alias("n_bars"),
		F.sum("trades").alias("n_trades"),          # 봉의 체결 수 합 → silver 체결 수와 같아야 함
		F.sum("volume").alias("vol_bars"),          # 봉의 거래량 합 → silver 수량 합과 같아야 함
		F.count_if(
			~F.col("open").between(F.col("low"), F.col("high"))
			| ~F.col("close").between(F.col("low"), F.col("high"))
		).alias("bad"),                             # 시가 · 종가가 저가~고가 밖인 봉
	).first()
	n_ticks, vol_ticks = src["n_ticks"], src["vol_ticks"]
	n_bars, n_trades, vol_bars, bad = chk["n_bars"], chk["n_trades"], chk["vol_bars"], chk["bad"]
	print(f"ticks={n_ticks} bars={n_bars} trades={n_trades} volume={vol_bars}/{vol_ticks} bad={bad}")

	if n_ticks == 0:
		raise ValueError(f"{day}: silver 에 이 날짜 체결이 없음 — silver 를 먼저 돌렸는지 확인")
	if n_trades != n_ticks or vol_bars != vol_ticks or bad:
		raise ValueError(f"{day}: 봉 검사 실패 — trades {n_trades}/{n_ticks} · "
			f"volume {vol_bars}/{vol_ticks} · 가격 순서 틀린 봉 {bad}개 — 쓰지 않고 멈춤")

	# 8) 쓰기 - silver.py 6) 과 같은 방식 (그 날짜 폴더 경로에 바로 덮어씀 · 멱등)
	bars.write.mode("overwrite").parquet(f"{output}/date={day}")
	print(f"OK {day}: 봉 {n_bars}개 · 체결 {n_ticks}건 → {output}/date={day}")

	spark.stop()    # 종료


if __name__ == "__main__":
	main()
