"""
复权因子 → MySQL stock_adj_factor

用法:
  python -c "from dig_adj_factor import dig_adj_factor; dig_adj_factor(full=True)"
  python -c "from dig_adj_factor import dig_adj_factor; dig_adj_factor()"
"""
from __future__ import annotations

import time
from datetime import date, timedelta

import pandas as pd

from database.db_manager import DBManager
from datasource.tushare_client import TushareService
from utils.logger import setup_logger, log

RATE_LIMIT_SEC = 0.35


def _ts_code(stock_id: str, location: str) -> str:
    loc_map = {
        'china.shenzhen': 'SZ',
        'china.shanghai': 'SH',
        'china.beijing': 'BJ',
    }
    return f"{stock_id}.{loc_map.get(location, 'SH')}"


def _launch_date_str(launch_date) -> str:
    if launch_date is None:
        return '19900101'
    if isinstance(launch_date, str):
        return launch_date.replace('-', '')[:8]
    return pd.to_datetime(launch_date).strftime('%Y%m%d')


def _next_day(dt) -> str:
    if isinstance(dt, str):
        dt = pd.to_datetime(dt)
    return (dt + timedelta(days=1)).strftime('%Y%m%d')


def dig_adj_factor(stock_ids: list = None, full: bool = False):
    """
    采集复权因子。
    :param full: True=从上市日全量；False=自本地最新日的次日增量
    """
    setup_logger()
    log.info(f"========== dig_adj_factor 开始 full={full} ==========")

    ts = TushareService()
    db = DBManager()
    from utils.market_ready import available_daily_end_yyyymmdd
    end = available_daily_end_yyyymmdd(ts_pro=ts.pro)
    log.info(f"增量截止日 end={end}（未就绪则不含当日）")

    stocks = db.get_stock_id_list_all()
    if stock_ids:
        id_set = set(stock_ids)
        stocks = [s for s in stocks if s.stock_id in id_set]

    log.info(f"待处理股票: {len(stocks)}")
    ok, skip, fail = 0, 0, 0

    for stock in stocks:
        stock_id = stock.stock_id
        location = stock.location
        ipo = _launch_date_str(getattr(stock, 'launch_date', None))

        if full:
            start = ipo
        else:
            latest = db.get_latest_adj_factor_date(stock_id)
            start = _next_day(latest) if latest else ipo

        if start > end:
            skip += 1
            continue

        symbol = _ts_code(stock_id, location)
        try:
            time.sleep(RATE_LIMIT_SEC)
            # get_adj_factor 内部已按年分段，可覆盖上市至今全历史（突破单次 6000 条上限）
            df = ts.get_adj_factor(symbol=symbol, start_date=start, end_date=end)
            if df is None or df.empty:
                skip += 1
                continue
            n = db.batch_upsert_adj_factor(stock_id, df)
            log.success(
                f"[adj_factor] {stock_id} upsert ~{n} rows={len(df)} ({start}~{end})"
            )
            ok += 1
        except Exception as e:
            fail += 1
            log.error(f"[adj_factor] {stock_id} 失败: {e}")

    log.info(f"========== dig_adj_factor 结束 ok={ok} skip={skip} fail={fail} ==========")


if __name__ == '__main__':
    dig_adj_factor(full=False)
