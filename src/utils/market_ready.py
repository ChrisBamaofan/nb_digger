"""
A 股日频数据「可获取截止日期」。

Tushare 当日日线/复权因子等通常要到晚上才齐；中午再跑增量时，
若本地已到上一交易日，应跳过，避免对全市场空打「今日」接口。
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, time
from typing import Any, Optional

# 当日数据默认视为 18:00 后才可取
DAILY_READY_HOUR = 18


def available_daily_end_date(
    now: Optional[datetime] = None,
    ready_hour: int = DAILY_READY_HOUR,
) -> date:
    """粗估：未到 ready_hour 则不含今天；并回退掉周末。"""
    now = now or datetime.now()
    d = now.date()
    if now.time() < time(int(ready_hour), 0):
        d -= timedelta(days=1)
    while d.weekday() >= 5:
        d -= timedelta(days=1)
    return d


def available_daily_end_yyyymmdd(
    now: Optional[datetime] = None,
    ready_hour: int = DAILY_READY_HOUR,
    ts_pro: Any = None,
) -> str:
    """
    返回 YYYYMMDD。
    若传入 tushare pro，则用 SSE trade_cal 取 ≤ 粗估日的最近开市日（更准，含节假日）。
    """
    rough = available_daily_end_date(now=now, ready_hour=ready_hour)
    end = rough.strftime('%Y%m%d')
    if ts_pro is None:
        return end
    try:
        start = (rough - timedelta(days=40)).strftime('%Y%m%d')
        cal = ts_pro.trade_cal(
            exchange='SSE',
            start_date=start,
            end_date=end,
            is_open='1',
        )
        if cal is not None and not cal.empty:
            return str(cal.sort_values('cal_date').iloc[-1]['cal_date'])
    except Exception:
        pass
    return end
