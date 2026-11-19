"""
数据中心只读查询：行情 / 每日指标 / 复权因子。
"""
from __future__ import annotations

from datetime import datetime
from typing import Any, Dict, List, Optional

import pandas as pd
from sqlalchemy import text

from database.db_manager import DBManager

CATALOG = [
    {
        'id': 'bar_day',
        'name': '日线 raw',
        'group': '行情',
        'table': 'stock_bar_raw',
        'scope': 'day',
    },
    {
        'id': 'bar_week',
        'name': '周线',
        'group': '行情',
        'table': 'stock_bar_raw',
        'scope': 'week',
    },
    {
        'id': 'bar_month',
        'name': '月线',
        'group': '行情',
        'table': 'stock_bar_raw',
        'scope': 'month',
    },
    {
        'id': 'bar_quarter',
        'name': '季线',
        'group': '行情',
        'table': 'stock_bar_raw',
        'scope': 'quarter',
    },
    {
        'id': 'bar_year',
        'name': '年线',
        'group': '行情',
        'table': 'stock_bar_raw',
        'scope': 'year',
    },
    {
        'id': 'daily_basic',
        'name': '每日指标（股息率/估值）',
        'group': '指标',
        'table': 'stock_daily_basic',
    },
    {
        'id': 'adj_factor',
        'name': '复权因子',
        'group': '指标',
        'table': 'stock_adj_factor',
    },
]


def list_catalog() -> List[dict]:
    return [{k: v for k, v in c.items() if k != 'table'} for c in CATALOG]


def _find(dataset: str) -> Optional[dict]:
    for c in CATALOG:
        if c['id'] == dataset:
            return c
    return None


def _norm_date(s: Optional[str]) -> Optional[str]:
    if not s:
        return None
    s = str(s).strip().replace('/', '-')
    if len(s) == 8 and s.isdigit():
        return f'{s[:4]}-{s[4:6]}-{s[6:8]}'
    return s[:10]


def _rows(df: pd.DataFrame) -> Dict[str, Any]:
    if df is None or df.empty:
        return {'columns': [], 'rows': [], 'count': 0}
    # datetime → str
    out = df.copy()
    for col in out.columns:
        if pd.api.types.is_datetime64_any_dtype(out[col]):
            out[col] = out[col].dt.strftime('%Y-%m-%d')
        else:
            out[col] = out[col].apply(
                lambda x: x.isoformat()[:10] if hasattr(x, 'isoformat') else (
                    None if pd.isna(x) else (float(x) if hasattr(x, 'as_tuple') else x)
                )
            )
    cols = list(out.columns)
    rows = out.where(pd.notnull(out), None).values.tolist()
    return {'columns': cols, 'rows': rows, 'count': len(rows)}


def query_dataset(
    dataset: str,
    stock_id: Optional[str] = None,
    start: Optional[str] = None,
    end: Optional[str] = None,
    limit: int = 100,
) -> Dict[str, Any]:
    meta = _find(dataset)
    if not meta:
        raise ValueError(f'unknown dataset: {dataset}')

    limit = max(1, min(int(limit or 100), 2000))
    start_d = _norm_date(start)
    end_d = _norm_date(end)
    sid = (stock_id or '').strip() or None

    db = DBManager()
    params: Dict[str, Any] = {'lim': limit}

    if dataset.startswith('bar_'):
        scope = meta['scope']
        sql = """
            SELECT stock_id, scope_type, trade_date,
                   start_price AS open, high_price AS high,
                   low_price AS low, end_price AS close,
                   volume, amount
            FROM stock_bar_raw
            WHERE scope_type = :scope
        """
        params['scope'] = scope
        if sid:
            sql += ' AND stock_id = :sid'
            params['sid'] = sid
        if start_d:
            sql += ' AND trade_date >= :start'
            params['start'] = start_d
        if end_d:
            sql += ' AND trade_date <= :end'
            params['end'] = end_d + ' 23:59:59'
        sql += ' ORDER BY trade_date DESC LIMIT :lim'
    elif dataset == 'daily_basic':
        sql = """
            SELECT stock_id, trade_date, close_price, pe, pe_ttm, pb, ps, ps_ttm,
                   dv_ratio, dv_ttm, turnover_rate, total_mv, circ_mv
            FROM stock_daily_basic
            WHERE 1=1
        """
        if sid:
            sql += ' AND stock_id = :sid'
            params['sid'] = sid
        if start_d:
            sql += ' AND trade_date >= :start'
            params['start'] = start_d
        if end_d:
            sql += ' AND trade_date <= :end'
            params['end'] = end_d
        sql += ' ORDER BY trade_date DESC LIMIT :lim'
    elif dataset == 'adj_factor':
        sql = """
            SELECT stock_id, trade_date, adj_factor, source
            FROM stock_adj_factor
            WHERE 1=1
        """
        if sid:
            sql += ' AND stock_id = :sid'
            params['sid'] = sid
        if start_d:
            sql += ' AND trade_date >= :start'
            params['start'] = start_d
        if end_d:
            sql += ' AND trade_date <= :end'
            params['end'] = end_d
        sql += ' ORDER BY trade_date DESC LIMIT :lim'
    else:
        raise ValueError(f'unsupported dataset: {dataset}')

    with db.Session() as session:
        result = session.execute(text(sql), params)
        col_names = list(result.keys())
        data = result.fetchall()
    df = pd.DataFrame(data, columns=col_names)
    payload = _rows(df)
    payload['dataset'] = dataset
    return payload


def dashboard_stats() -> Dict[str, Any]:
    db = DBManager()
    stats = {}
    queries = {
        'bar_day': "SELECT MAX(trade_date) FROM stock_bar_raw WHERE scope_type='day'",
        'bar_week': "SELECT MAX(trade_date) FROM stock_bar_raw WHERE scope_type='week'",
        'bar_month': "SELECT MAX(trade_date) FROM stock_bar_raw WHERE scope_type='month'",
        'bar_quarter': "SELECT MAX(trade_date) FROM stock_bar_raw WHERE scope_type='quarter'",
        'bar_year': "SELECT MAX(trade_date) FROM stock_bar_raw WHERE scope_type='year'",
        'daily_basic': 'SELECT MAX(trade_date) FROM stock_daily_basic',
        'adj_factor': 'SELECT MAX(trade_date) FROM stock_adj_factor',
        'daily_basic_rows': 'SELECT COUNT(*) FROM stock_daily_basic',
        'company_rows': 'SELECT COUNT(*) FROM stock_company_info',
    }
    with db.Session() as session:
        for k, sql in queries.items():
            try:
                v = session.execute(text(sql)).scalar()
                if hasattr(v, 'isoformat'):
                    v = v.isoformat()[:10]
                stats[k] = v
            except Exception as e:
                stats[k] = None
                stats[k + '_err'] = str(e)
    stats['generated_at'] = datetime.now().isoformat(timespec='seconds')
    return stats
