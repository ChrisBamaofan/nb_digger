"""
股票列表同步：新上市 / 退市(含暂停) / ST 纳入 / ST 恢复正常。

数据源：
  - Tushare stock_basic (list_status=L/D/P)  https://tushare.pro/document/2?doc_id=25
  - Tushare stock_st (按交易日)              https://tushare.pro/document/2?doc_id=397

复用：
  - TushareService.check_new_stocks / check_delisted_stocks / map_tushare_to_stock_basic
  - DBManager.update_basic_info / update_delisted_status

用法：
  python -c "from dig_stock_list import dig_stock_list; print(dig_stock_list())"
"""
from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional, Set, Tuple

import pandas as pd

from database.db_manager import DBManager
from datasource.tushare_client import TushareService
from utils.logger import log, setup_logger


def _ensure_st_columns(db: DBManager) -> None:
    """若缺 is_st / st_type 则自动加列。"""
    with db.Session() as session:
        from sqlalchemy import text
        rows = session.execute(text(
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS "
            "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='stock_basic_info' "
            "AND COLUMN_NAME IN ('is_st','st_type')"
        )).fetchall()
        have = {r[0] for r in rows}
        if 'is_st' not in have:
            session.execute(text(
                "ALTER TABLE stock_basic_info "
                "ADD COLUMN is_st TINYINT(1) NOT NULL DEFAULT 0 "
                "COMMENT '是否ST/*ST等风险警示' AFTER is_new"
            ))
            log.info('已添加列 stock_basic_info.is_st')
        if 'st_type' not in have:
            session.execute(text(
                "ALTER TABLE stock_basic_info "
                "ADD COLUMN st_type VARCHAR(32) NULL DEFAULT NULL "
                "COMMENT 'ST类型（如ST/*ST）' AFTER is_st"
            ))
            log.info('已添加列 stock_basic_info.st_type')
        session.commit()


def _fetch_basic(ts: TushareService, list_status: str) -> pd.DataFrame:
    fields = (
        'ts_code,symbol,name,area,industry,fullname,enname,cnspell,market,exchange,'
        'curr_type,list_status,list_date,delist_date,is_hs,act_name,act_ent_type'
    )
    df = ts.pro.stock_basic(exchange='', list_status=list_status, fields=fields)
    if df is None or df.empty:
        return pd.DataFrame()
    return df


def _symbol_from_ts_code(ts_code: str) -> str:
    return TushareService.convert_to_basic_stock_id(ts_code)


def _sync_new_listings(ts: TushareService, db: DBManager, listed_df: pd.DataFrame) -> Dict[str, Any]:
    """对比 Tushare 上市列表，插入本地没有的新股（is_new=1）。"""
    all_stocks = db.get_all_stock_basic_rows(include_retired=True)
    existing_ts = set()
    existing_symbols = set()
    for s in all_stocks:
        if not s.stock_id:
            continue
        existing_symbols.add(str(s.stock_id))
        if not s.location:
            continue
        try:
            existing_ts.add(TushareService.convert_stock_id(s.stock_id, s.location))
        except Exception:
            # 历史脏 location（如 china.xsb）忽略，靠 symbol 去重
            pass
    if listed_df.empty:
        return {'new_count': 0, 'new_ids': []}

    tushare_codes = set(listed_df['ts_code'].astype(str).tolist())
    new_codes = sorted(tushare_codes - existing_ts)
    inserted = []
    for ts_code in new_codes:
        sid = _symbol_from_ts_code(ts_code)
        if sid in existing_symbols:
            continue
        row = listed_df[listed_df['ts_code'] == ts_code].iloc[0]
        try:
            mapped = ts.map_tushare_to_stock_basic(row, is_new=1, with_market_value=False)
            mapped['is_st'] = 0
            mapped['st_type'] = None
            db.update_basic_info(mapped)
            inserted.append(mapped['stock_id'])
            existing_symbols.add(mapped['stock_id'])
            log.info(f"新股入库: {mapped['stock_id']} {mapped.get('stock_name')}")
        except Exception as e:
            log.error(f"新股入库失败 {ts_code}: {e}")
    return {'new_count': len(inserted), 'new_ids': inserted}


def _sync_delist_and_pause(
    db: DBManager,
    listed_df: pd.DataFrame,
    delisted_df: pd.DataFrame,
    paused_df: pd.DataFrame,
) -> Dict[str, Any]:
    """退市/暂停 → is_retired=1；仍上市但被误标退市 → 恢复。"""
    all_stocks = db.get_all_stock_basic_rows(include_retired=True)
    by_id = {s.stock_id: s for s in all_stocks if s.stock_id}

    retired_map: Dict[str, Optional[str]] = {}  # stock_id -> delist_date str
    for df in (delisted_df, paused_df):
        if df is None or df.empty:
            continue
        for _, row in df.iterrows():
            sid = _symbol_from_ts_code(str(row['ts_code']))
            retired_map[sid] = str(row['delist_date']) if pd.notna(row.get('delist_date')) else None

    listed_ids = set()
    if listed_df is not None and not listed_df.empty:
        listed_ids = {_symbol_from_ts_code(str(c)) for c in listed_df['ts_code'].tolist()}

    newly_retired = []
    name_updates = 0
    for sid, delist_date in retired_map.items():
        existing = by_id.get(sid)
        if existing is None:
            continue
        patch: Dict[str, Any] = {'stock_id': sid, 'is_retired': 1, 'is_new': 0}
        if delist_date:
            try:
                patch['delist_date'] = pd.to_datetime(delist_date)
            except Exception:
                pass
        # 同步退市后名称（若 Tushare D 列表有 name）
        row = None
        for df in (delisted_df, paused_df):
            if df is None or df.empty:
                continue
            hit = df[df['symbol'].astype(str) == sid] if 'symbol' in df.columns else pd.DataFrame()
            if hit.empty and 'ts_code' in df.columns:
                hit = df[df['ts_code'].astype(str).str.startswith(sid + '.')]
            if not hit.empty:
                row = hit.iloc[0]
                break
        if row is not None and pd.notna(row.get('name')):
            patch['stock_name'] = str(row['name'])
        need = (not existing.is_retired) or (
            delist_date and not getattr(existing, 'delist_date', None)
        )
        if need or 'stock_name' in patch:
            db.update_basic_info(patch)
            if not existing.is_retired:
                newly_retired.append(sid)

    revived = []
    for sid in listed_ids:
        existing = by_id.get(sid)
        if existing is None:
            continue
        if existing.is_retired:
            db.update_basic_info({'stock_id': sid, 'is_retired': 0, 'delist_date': None})
            revived.append(sid)

    # 对仍上市的票，轻量同步名称/行业等元数据（不拉市值）
    meta_updated = 0
    if listed_df is not None and not listed_df.empty:
        for _, row in listed_df.iterrows():
            sid = _symbol_from_ts_code(str(row['ts_code']))
            existing = by_id.get(sid)
            if existing is None:
                continue
            new_name = str(row['name']) if pd.notna(row.get('name')) else None
            patch = {'stock_id': sid, 'is_retired': 0}
            changed = False
            if new_name and new_name != existing.stock_name:
                patch['stock_name'] = new_name
                changed = True
            for src, dst, maxlen in (
                ('industry', 'industry', 100),
                ('fullname', 'fullname', 50),
                ('cnspell', 'cnspell', 50),
                ('market', 'market', 20),
                ('is_hs', 'is_hs', 5),
                ('act_name', 'act_name', 50),
                ('act_ent_type', 'act_ent_type', 50),
            ):
                val = row.get(src)
                if pd.isna(val):
                    continue
                val = str(val)[:maxlen]
                if getattr(existing, dst, None) != val:
                    patch[dst] = val
                    changed = True
            if changed:
                db.update_basic_info(patch)
                meta_updated += 1
                name_updates += 1

    return {
        'newly_retired': newly_retired,
        'newly_retired_count': len(newly_retired),
        'revived': revived,
        'revived_count': len(revived),
        'meta_updated': meta_updated,
    }


def _st_type_from_name(name: str) -> Optional[str]:
    """从证券简称推断 ST 类型（stock_st 无权限时的回退）。"""
    if not name:
        return None
    n = str(name).upper().replace(' ', '')
    for tag in ('*ST', 'S*ST', 'SST', 'ST'):
        if tag in n:
            return tag if tag != 'S*ST' else '*ST'
    return None


def _st_from_listed_names(listed_df: pd.DataFrame) -> Dict[str, str]:
    out: Dict[str, str] = {}
    if listed_df is None or listed_df.empty:
        return out
    for _, row in listed_df.iterrows():
        name = str(row['name']) if pd.notna(row.get('name')) else ''
        typ = _st_type_from_name(name)
        if typ:
            out[_symbol_from_ts_code(str(row['ts_code']))] = typ
    return out


def _fetch_st_set(
    ts: TushareService,
    trade_date: Optional[str] = None,
    listed_df: Optional[pd.DataFrame] = None,
) -> Tuple[Dict[str, str], str]:
    """
    返回 {stock_id: type_name}, 实际使用的 trade_date / 来源说明。
    优先 stock_st；无权限或空结果时，用上市列表简称中的 ST/*ST 回退。
    """
    if not trade_date:
        trade_date = ts._get_latest_trade_date()

    tried = []
    d = trade_date
    for _ in range(6):
        tried.append(d)
        try:
            df = ts.pro.stock_st(trade_date=d)
        except Exception as e:
            log.warning(f'stock_st({d}) 失败: {e}')
            df = None
        if df is not None and not df.empty:
            out: Dict[str, str] = {}
            for _, row in df.iterrows():
                sid = _symbol_from_ts_code(str(row['ts_code']))
                typ = str(row.get('type_name') or row.get('type') or 'ST')
                out[sid] = typ
            log.info(f'stock_st trade_date={d} rows={len(df)} unique={len(out)}')
            return out, d
        try:
            dt = datetime.strptime(d, '%Y%m%d').date() - timedelta(days=1)
            d = dt.strftime('%Y%m%d')
        except Exception:
            break

    fallback = _st_from_listed_names(listed_df if listed_df is not None else pd.DataFrame())
    log.warning(
        f'stock_st 不可用 tried={tried}；回退简称识别 ST={len(fallback)}'
    )
    return fallback, f'{trade_date}(name)'


def _sync_st(db: DBManager, st_map: Dict[str, str], listed_df: pd.DataFrame) -> Dict[str, Any]:
    """
    纳入 ST：今日 stock_st 中的票 is_st=1。
    恢复正常：本地 is_st=1 但不在今日 ST 列表 → is_st=0。
    同时用上市列表名称纠偏（摘帽后名称常变）。
    """
    all_stocks = db.get_all_stock_basic_rows(include_retired=True)
    name_by_id = {}
    if listed_df is not None and not listed_df.empty:
        for _, row in listed_df.iterrows():
            name_by_id[_symbol_from_ts_code(str(row['ts_code']))] = (
                str(row['name']) if pd.notna(row.get('name')) else None
            )

    entered = []
    cleared = []
    for s in all_stocks:
        sid = s.stock_id
        if not sid:
            continue
        was_st = bool(getattr(s, 'is_st', False))
        if sid in st_map:
            patch = {
                'stock_id': sid,
                'is_st': 1,
                'st_type': st_map[sid],
            }
            if name_by_id.get(sid):
                patch['stock_name'] = name_by_id[sid]
            if (not was_st) or (getattr(s, 'st_type', None) != st_map[sid]) or (
                name_by_id.get(sid) and name_by_id[sid] != s.stock_name
            ):
                db.update_basic_info(patch)
            if not was_st:
                entered.append(sid)
        else:
            if was_st:
                patch = {'stock_id': sid, 'is_st': 0, 'st_type': None}
                if name_by_id.get(sid):
                    patch['stock_name'] = name_by_id[sid]
                db.update_basic_info(patch)
                cleared.append(sid)

    return {
        'st_count': len(st_map),
        'st_entered': entered,
        'st_entered_count': len(entered),
        'st_cleared': cleared,
        'st_cleared_count': len(cleared),
    }


def _bootstrap_new_stocks(db: DBManager, fill_market: bool = True, fill_finance: bool = True) -> Dict[str, Any]:
    """
    对齐原 dig_new_stock_info：
      1) stock_basic_info 已插入且 is_new=1
      2) 补日线 raw + 复权因子（现代权威表）
      3) 补三表财报 + 同比
      4) 成功后 is_new=0
    周期线交给日常 agg_* 任务（或 API 单票增量）。
    """
    entities = db.get_new_stock_entities()
    if not entities:
        return {'bootstrap_count': 0, 'bootstrap_ids': [], 'bootstrap_fail': []}

    ids = [e.stock_id for e in entities]
    log.info(f'新股补数开始: {len(ids)} 只 → {ids[:20]}')
    fail: List[str] = []

    if fill_market:
        try:
            import dig_bar_raw
            dig_bar_raw.dig_day_raw(stock_ids=ids, full=True)
        except Exception as e:
            log.error(f'新股 dig_day_raw 失败: {e}')
            fail.append(f'day_raw:{e}')
        try:
            import dig_adj_factor
            dig_adj_factor.dig_adj_factor(stock_ids=ids, full=True)
        except Exception as e:
            log.error(f'新股 dig_adj_factor 失败: {e}')
            fail.append(f'adj:{e}')
        try:
            import dig_daily_basic
            # 市值快照：拉近几日即可回写 basic
            dig_daily_basic.dig_daily_basic(last_n_trade_days=5)
        except Exception as e:
            log.warning(f'新股后 dig_daily_basic 跳过: {e}')

    if fill_finance:
        try:
            import dig_finance_report_tushare as dig_tsh
            dig_tsh.dig_income_statment_tushare(stock_list=entities)
            dig_tsh.dig_income_statment_yoy_tushare(stock_list=entities)
            dig_tsh.dig_balance_sheet_tushare(stock_list=entities)
            dig_tsh.dig_balance_sheet_yoy_tushare(stock_list=entities)
            dig_tsh.dig_cash_flow_statement_tushare(stock_list=entities)
            dig_tsh.dig_cash_flow_statement_yoy_tushare(stock_list=entities)
        except Exception as e:
            log.error(f'新股财报补数失败: {e}')
            fail.append(f'finance:{e}')

    cleared = []
    for e in entities:
        try:
            db.update_basic_info({'stock_id': e.stock_id, 'is_new': 0})
            cleared.append(e.stock_id)
        except Exception as ex:
            log.error(f'清除 is_new 失败 {e.stock_id}: {ex}')
            fail.append(e.stock_id)

    log.info(f'新股补数结束 cleared={len(cleared)} fail={fail[:5]}')
    return {
        'bootstrap_count': len(ids),
        'bootstrap_ids': ids,
        'bootstrap_cleared': cleared,
        'bootstrap_fail': fail,
    }


def dig_stock_list(bootstrap_new: bool = True) -> dict:
    """
    :param bootstrap_new: True 时对 is_new=1 补行情+财报（对齐原 dig_new_stock_info）
    """
    setup_logger()
    log.info('========== dig_stock_list 开始 ==========')
    ts = TushareService()
    db = DBManager()
    _ensure_st_columns(db)

    listed_df = _fetch_basic(ts, 'L')
    log.info(f'stock_basic L rows={len(listed_df)}')
    delisted_df = _fetch_basic(ts, 'D')
    log.info(f'stock_basic D rows={len(delisted_df)}')
    try:
        paused_df = _fetch_basic(ts, 'P')
        log.info(f'stock_basic P rows={len(paused_df)}')
    except Exception as e:
        log.warning(f'stock_basic P 拉取失败（可忽略）: {e}')
        paused_df = pd.DataFrame()

    new_info = _sync_new_listings(ts, db, listed_df)
    retire_info = _sync_delist_and_pause(db, listed_df, delisted_df, paused_df)

    st_map, st_date = _fetch_st_set(ts, listed_df=listed_df)
    st_info = _sync_st(db, st_map, listed_df)

    boot_info: Dict[str, Any] = {'bootstrap_count': 0, 'bootstrap_ids': []}
    if bootstrap_new:
        boot_info = _bootstrap_new_stocks(db)

    summary = {
        'ok': True,
        'listed': len(listed_df),
        'delisted_universe': len(delisted_df),
        'paused_universe': len(paused_df) if paused_df is not None else 0,
        **new_info,
        **retire_info,
        'st_trade_date': st_date,
        **st_info,
        **boot_info,
    }
    log.info(
        f"========== dig_stock_list 结束 "
        f"new={summary['new_count']} boot={summary.get('bootstrap_count', 0)} "
        f"retired+={summary['newly_retired_count']} revived={summary['revived_count']} "
        f"st_in={summary['st_entered_count']} st_out={summary['st_cleared_count']} "
        f"st_total={summary['st_count']} =========="
    )
    if summary['new_ids']:
        log.info(f"新股: {summary['new_ids'][:30]}")
    if summary['newly_retired']:
        log.info(f"新标记退市: {summary['newly_retired'][:30]}")
    if summary['st_entered']:
        log.info(f"新进ST: {summary['st_entered'][:30]}")
    if summary['st_cleared']:
        log.info(f"摘帽/离ST: {summary['st_cleared'][:30]}")
    return summary


if __name__ == '__main__':
    print(dig_stock_list())
