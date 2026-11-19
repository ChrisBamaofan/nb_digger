"""
Tushare stock_company（公司简介/主营业务等）→ MySQL stock_company_info

按交易所分批拉取（单次上限约 4500）。introduction/main_business 需显式 fields。

用法:
  python -c "from dig_stock_company import dig_stock_company; dig_stock_company()"
"""
from __future__ import annotations

import time
from typing import List, Optional

import pandas as pd

from database.db_manager import DBManager
from datasource.tushare_client import TushareService
from utils.logger import setup_logger, log

RATE_LIMIT_SEC = 0.35

EXCHANGES = ('SSE', 'SZSE', 'BSE')

FIELDS = (
    'ts_code,com_name,com_id,exchange,chairman,manager,secretary,'
    'reg_capital,setup_date,province,city,introduction,website,email,'
    'office,employees,main_business,business_scope'
)


def _normalize(raw: pd.DataFrame) -> pd.DataFrame:
    if raw is None or raw.empty:
        return pd.DataFrame()
    df = raw.copy()
    df['stock_id'] = df['ts_code'].astype(str).map(TushareService.convert_to_basic_stock_id)
    return df


def dig_stock_company(exchanges: Optional[List[str]] = None) -> dict:
    setup_logger()
    log.info('========== dig_stock_company 开始 ==========')
    ts = TushareService()
    db = DBManager()
    ex_list = list(exchanges or EXCHANGES)

    ok, fail, rows = 0, 0, 0
    for ex in ex_list:
        try:
            time.sleep(RATE_LIMIT_SEC)
            raw = ts.pro.stock_company(exchange=ex, fields=FIELDS)
            df = _normalize(raw)
            if df.empty:
                log.info(f'{ex}: 无数据')
                continue
            n = db.batch_upsert_stock_company_info(df)
            rows += len(df)
            ok += 1
            log.success(f'{ex}: upsert companies={len(df)} affected~{n}')
        except Exception as e:
            fail += 1
            log.error(f'{ex}: 失败 {e}')

    log.info(f'========== dig_stock_company 结束 ok={ok} fail={fail} rows={rows} ==========')
    return {'ok': ok, 'fail': fail, 'rows': rows}


if __name__ == '__main__':
    dig_stock_company()
