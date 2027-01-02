"""한국거래소(KRX) 거래일 판단.

Airflow에 의존하지 않는 순수 함수라서 로컬에서 바로 테스트할 수 있어요.
DAG에서는 이 함수를 @task.short_circuit 태스크 안에서 호출해요.
"""

from exchange_calendars import get_calendar

_XKRX = get_calendar("XKRX")


def is_trading_day(ds: str) -> bool:
    """ds(YYYY-MM-DD) 날짜가 KRX 거래일이면 True, 휴장일이면 False."""
    return bool(_XKRX.is_session(ds))


def open_time(ds: str) -> str:
    """ds 날짜의 정규장 개장 시각(HH:MM). 보통 09:00, 새해 첫 거래일은 10:00.

    수능일은 라이브러리에 그해 날짜가 들어 있어야 10:00 이 나온다(4.13.4 에는 2026 · 2027 년이 없음).
    """
    return _XKRX.session_open(ds).tz_convert("Asia/Seoul").strftime("%H:%M")
