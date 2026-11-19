"""
日线不复权 → MySQL stock_bar_raw (scope=day, price_type=raw)

用法:
  # 全量（无本地日线时从上市日拉到今天）
  python -c "from dig_bar_raw import dig_day_raw; dig_day_raw(full=True)"

  # 增量（默认）
  python -c "from dig_bar_raw import dig_day_raw; dig_day_raw()"

  # 指定股票
  dig_day_raw(stock_ids=['000001'], full=True)
"""
from __future__ import annotations

import time
from datetime import timedelta

import pandas as pd

from database.db_manager import DBManager
from datasource.tushare_client import TushareService
from utils.logger import setup_logger, log
from utils.market_ready import available_daily_end_yyyymmdd

RATE_LIMIT_SEC = 0.35
SEGMENT_YEARS = 10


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


def _fetch_and_upsert_day_raw(
    ts: TushareService,
    db: DBManager,
    stock_id: str,
    location: str,
    start_date: str,
    end_date: str,
) -> int:
    symbol = _ts_code(stock_id, location)
    total = 0
    cur_start = pd.to_datetime(start_date)
    dt_end = pd.to_datetime(end_date)

    while cur_start <= dt_end:
        seg_end = min(
            cur_start + pd.DateOffset(years=SEGMENT_YEARS) - timedelta(days=1),
            dt_end,
        )
        s_str = cur_start.strftime('%Y%m%d')
        e_str = seg_end.strftime('%Y%m%d')

        raw = ts.get_adj_stock_data(
            symbol=symbol,
            period='daily',
            start_date=s_str,
            end_date=e_str,
            adjust=None,
        )
        if raw is not None and not raw.empty:
            db_data = DBManager.convert_to_db_format_tushare(stock_id, raw, 'day')
            db.batch_upsert_bar_raw(
                data_df=db_data,
                scope_type='day',
                stock_id=stock_id,
                price_type='raw',
            )
            total += len(db_data)

        cur_start = seg_end + timedelta(days=1)
        time.sleep(RATE_LIMIT_SEC)

    return total


def dig_day_raw(stock_ids: list = None, full: bool = False):
    """
    采集不复权日线写入 stock_bar_raw。
    :param stock_ids: 限定股票代码列表；None=全部未退市
    :param full: True=忽略本地进度，从上市日全量拉；False=增量
    """
    setup_logger()
    log.info(f"========== dig_day_raw 开始 full={full} ==========")

    ts = TushareService()
    db = DBManager()
    # 未到晚间数据就绪点时，end=上一交易日，避免已齐票空打「今日」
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
            latest = db.get_latest_bar_raw_date(stock_id, 'day')
            start = _next_day(latest) if latest else ipo

        if start > end:
            skip += 1
            continue

        try:
            n = _fetch_and_upsert_day_raw(ts, db, stock_id, location, start, end)
            if n > 0:
                log.success(f"[day/raw] {stock_id} 写入 {n} 条 ({start}~{end})")
            ok += 1
        except Exception as e:
            fail += 1
            log.error(f"[day/raw] {stock_id} 失败: {e}")

    log.info(f"========== dig_day_raw 结束 ok={ok} skip={skip} fail={fail} ==========")


if __name__ == '__main__':
    dig_day_raw(full=False)
