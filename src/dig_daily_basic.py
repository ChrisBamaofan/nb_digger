"""
Tushare daily_basic（每日指标，含股息率 dv_ratio/dv_ttm、PE/PB 等）→ MySQL stock_daily_basic

按【交易日】整表拉取（一天一次请求覆盖全市场），比按票循环高效。

用法:
  # 增量（默认）：从库内最新日的下一交易日拉到今天
  python -c "from dig_daily_basic import dig_daily_basic; dig_daily_basic()"

  # 指定区间（含首尾，YYYYMMDD）
  dig_daily_basic(start_date='20260101', end_date='20261107')

  # 仅最近 N 个交易日（调试）
  dig_daily_basic(last_n_trade_days=5)
"""
from __future__ import annotations

import time
from datetime import date, timedelta
from typing import List, Optional

import pandas as pd

from database.db_manager import DBManager
from datasource.tushare_client import TushareService
from utils.logger import setup_logger, log

RATE_LIMIT_SEC = 0.35

FIELDS = (
    "ts_code,trade_date,close,turnover_rate,turnover_rate_f,volume_ratio,"
    "pe,pe_ttm,pb,ps,ps_ttm,dv_ratio,dv_ttm,"
    "total_share,float_share,free_share,total_mv,circ_mv,limit_status"
)


def _normalize_df(raw: pd.DataFrame) -> pd.DataFrame:
    if raw is None or raw.empty:
        return pd.DataFrame()
    df = raw.copy()
    df['stock_id'] = df['ts_code'].astype(str).map(TushareService.convert_to_basic_stock_id)
    df['trade_date'] = pd.to_datetime(df['trade_date'].astype(str))
    return df


def _list_trade_dates(ts: TushareService, start: str, end: str) -> List[str]:
    """YYYYMMDD 开闭区间内的上交所交易日列表。"""
    try:
        cal = ts.pro.trade_cal(
            exchange='SSE',
            start_date=start,
            end_date=end,
            is_open='1',
            fields='cal_date,is_open',
        )
        if cal is None or cal.empty:
            return []
        return sorted(cal['cal_date'].astype(str).tolist())
    except Exception as e:
        log.warning(f"trade_cal 失败，回退自然日扫描: {e}")
        out = []
        cur = pd.to_datetime(start)
        last = pd.to_datetime(end)
        while cur <= last:
            if cur.weekday() < 5:
                out.append(cur.strftime('%Y%m%d'))
            cur += timedelta(days=1)
        return out


def dig_daily_basic(
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    last_n_trade_days: Optional[int] = None,
    full_from: Optional[str] = None,
):
    """
    :param start_date/end_date: 显式区间 YYYYMMDD
    :param last_n_trade_days: 仅拉最近 N 个交易日（优先于增量）
    :param full_from: 若库空且未指定 start，则从该日开始（默认 20180101）
    """
    setup_logger()
    log.info("========== dig_daily_basic 开始 ==========")

    ts = TushareService()
    db = DBManager()
    from utils.market_ready import available_daily_end_yyyymmdd
    # 未显式指定 end 时，用「日频可获取截止日」（18:00 前不含当日）
    end = (end_date or available_daily_end_yyyymmdd(ts_pro=ts.pro)).replace('-', '')[:8]
    log.info(f"daily_basic 截止日 end={end}")

    if last_n_trade_days and last_n_trade_days > 0:
        # 多取一段日历再截最后 N 个交易日
        probe_start = (date.today() - timedelta(days=last_n_trade_days * 3 + 10)).strftime('%Y%m%d')
        dates = _list_trade_dates(ts, probe_start, end)[-last_n_trade_days:]
    elif start_date:
        start = start_date.replace('-', '')[:8]
        dates = _list_trade_dates(ts, start, end)
    else:
        latest = db.get_latest_daily_basic_date()
        if latest is None:
            start = (full_from or '20180101').replace('-', '')[:8]
            log.info(f"库内无 daily_basic，自 {start} 开始")
        else:
            start = (pd.to_datetime(latest) + timedelta(days=1)).strftime('%Y%m%d')
            log.info(f"增量自 {start}（库内最新 {latest}）")
        if start > end:
            log.info("已是最新，无需拉取；仍同步市值快照")
            synced = 0
            try:
                synced = db.sync_basic_mv_from_daily_basic()
                log.success(f"已同步最新市值/股本到 stock_basic_info: {synced} 行")
            except Exception as e:
                log.error(f"同步市值到 stock_basic_info 失败: {e}")
            log.info(f"========== dig_daily_basic 结束 skip mv_synced={synced} ==========")
            return {'ok': 0, 'skip': 1, 'rows': 0, 'mv_synced': synced}
        dates = _list_trade_dates(ts, start, end)

    log.info(f"待拉取交易日数: {len(dates)} ({dates[0] if dates else '-'} ~ {dates[-1] if dates else '-'})")

    ok, skip, fail, rows = 0, 0, 0, 0
    for i, d in enumerate(dates, 1):
        try:
            time.sleep(RATE_LIMIT_SEC)
            raw = ts.pro.daily_basic(trade_date=d, fields=FIELDS)
            df = _normalize_df(raw)
            if df.empty:
                skip += 1
                log.info(f"[{i}/{len(dates)}] {d} 无数据，跳过")
                continue
            n = db.batch_upsert_daily_basic(df)
            rows += len(df)
            ok += 1
            log.success(f"[{i}/{len(dates)}] {d} upsert stocks={len(df)} affected~{n}")
        except Exception as e:
            fail += 1
            log.error(f"[{i}/{len(dates)}] {d} 失败: {e}")

    synced = 0
    if ok > 0 or db.get_latest_daily_basic_date() is not None:
        try:
            synced = db.sync_basic_mv_from_daily_basic()
            log.success(f"已同步最新市值/股本到 stock_basic_info: {synced} 行")
        except Exception as e:
            log.error(f"同步市值到 stock_basic_info 失败: {e}")

    log.info(
        f"========== dig_daily_basic 结束 ok={ok} skip={skip} fail={fail} "
        f"rows={rows} mv_synced={synced} =========="
    )
    return {'ok': ok, 'skip': skip, 'fail': fail, 'rows': rows, 'mv_synced': synced}


if __name__ == '__main__':
    dig_daily_basic(last_n_trade_days=3)
