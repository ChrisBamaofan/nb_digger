"""
数据新鲜度 + 覆盖率。

仅看 MAX(trade_date) 会误判：只要有一只股票到了最新日，总览就显示「已对齐」，
但 forecast/回测需要的是「活跃股票是否大多都有该日数据」。
"""
from __future__ import annotations

from datetime import date, datetime
from typing import Any, Dict, Optional

from sqlalchemy import text

# 活跃股中，最新日有数据的占比低于此阈值 → 视为未完成（仍建议跑增量）
COVER_OK_RATIO = 0.90

# stock_bar_raw 各周期权威 price_type（与 Java StockPerDayFinalRepository 一致）
_BAR_PRICE_TYPE = {
    'day': 'raw',
    'week': 'qfq',
    'month': 'qfq',
    'quarter': 'qfq',
    'year': 'qfq',
}


def _as_date(v) -> Optional[date]:
    if v is None:
        return None
    if isinstance(v, datetime):
        return v.date()
    if isinstance(v, date):
        return v
    s = str(v).strip()[:10]
    if not s or s.lower() == 'none':
        return None
    try:
        return datetime.strptime(s.replace('/', '-'), '%Y-%m-%d').date()
    except Exception:
        return None


def _fmt(d: Optional[date]) -> Optional[str]:
    return d.isoformat() if d else None


def active_stock_count(session) -> int:
    try:
        n = session.execute(
            text("SELECT COUNT(*) FROM stock_basic_info WHERE IFNULL(is_retired,0)=0")
        ).scalar()
        return int(n or 0)
    except Exception:
        return 0


def bar_max_date(session, scope: str) -> Optional[date]:
    try:
        return _as_date(
            session.execute(
                text("SELECT MAX(trade_date) FROM stock_bar_raw WHERE scope_type=:s"),
                {'s': scope},
            ).scalar()
        )
    except Exception:
        return None


def bar_cover_count(session, scope: str, as_of: date, price_type: Optional[str] = None) -> int:
    """最新日有数据的股票数。优先走 (scope_type, trade_date) 索引，避免全表 COUNT。"""
    if as_of is None:
        return 0
    pt = price_type if price_type is not None else _BAR_PRICE_TYPE.get(scope)
    try:
        if pt:
            sql = text(
                "SELECT COUNT(*) FROM stock_bar_raw "
                "WHERE scope_type=:s AND trade_date=:d AND price_type=:p"
            )
            n = session.execute(sql, {'s': scope, 'd': as_of, 'p': pt}).scalar()
        else:
            sql = text(
                "SELECT COUNT(*) FROM stock_bar_raw "
                "WHERE scope_type=:s AND trade_date=:d"
            )
            n = session.execute(sql, {'s': scope, 'd': as_of}).scalar()
        return int(n or 0)
    except Exception:
        return 0


def table_max_date(session, table: str) -> Optional[date]:
    try:
        return _as_date(
            session.execute(text(f"SELECT MAX(trade_date) FROM {table}")).scalar()
        )
    except Exception:
        return None


def table_cover_count(session, table: str, as_of: date) -> int:
    """按日覆盖行数。daily_basic/adj 通常 (stock_id, trade_date) 唯一，用 COUNT(*) 走日期索引。"""
    if as_of is None:
        return 0
    try:
        n = session.execute(
            text(f"SELECT COUNT(*) FROM {table} WHERE trade_date=:d"),
            {'d': as_of},
        ).scalar()
        return int(n or 0)
    except Exception:
        return 0


def coverage_payload(
    max_dt: Optional[date],
    covered: int,
    universe: int,
) -> Dict[str, Any]:
    ratio = (float(covered) / float(universe)) if universe > 0 else 0.0
    complete = bool(max_dt) and universe > 0 and ratio >= COVER_OK_RATIO
    return {
        'max_date': _fmt(max_dt),
        'covered': covered,
        'universe': universe,
        'ratio': round(ratio, 4),
        'pct': round(ratio * 100, 1),
        'complete': complete,
        'display': (
            f"{_fmt(max_dt) or '-'} · {covered}/{universe} ({round(ratio * 100, 1)}%)"
            if max_dt
            else '-'
        ),
    }


_FRESH_CACHE: Dict[str, Any] = {'ts': 0.0, 'data': None}
_FRESH_TTL_SEC = 45.0


def collect_freshness(session, use_cache: bool = True) -> Dict[str, Any]:
    """供 dashboard / due 共用：日期 + 覆盖率。短 TTL 缓存，避免总览/due 连打拖慢。"""
    import time as _time

    now = _time.time()
    if use_cache and _FRESH_CACHE.get('data') is not None:
        if now - float(_FRESH_CACHE.get('ts') or 0) < _FRESH_TTL_SEC:
            return _FRESH_CACHE['data']

    universe = active_stock_count(session)
    out: Dict[str, Any] = {'universe': universe}

    for scope, key in [
        ('day', 'bar_day'),
        ('week', 'bar_week'),
        ('month', 'bar_month'),
        ('quarter', 'bar_quarter'),
        ('year', 'bar_year'),
    ]:
        mx = bar_max_date(session, scope)
        cov = bar_cover_count(session, scope, mx) if mx else 0
        out[key] = coverage_payload(mx, cov, universe)

    # 复权/每日指标表体量大，总览不做按日覆盖扫描（易拖死 UI）；只报 MAX 日期。
    # K 线覆盖率已足够发现「MAX 看着齐、实际只写了少数股票」的问题。
    for table, key in [
        ('stock_adj_factor', 'adj_factor'),
        ('stock_daily_basic', 'daily_basic'),
    ]:
        mx = table_max_date(session, table)
        item = coverage_payload(mx, universe if mx else 0, universe)
        item['cover_skipped'] = True
        item['display'] = _fmt(mx) or '-'
        out[key] = item

    _FRESH_CACHE['ts'] = now
    _FRESH_CACHE['data'] = out
    return out
