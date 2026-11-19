"""
全 A 股：stock_bar_raw(scope=week/month/quarter/year, qfq 聚合结果)
  vs stock_per_day_final(同 scope)；final 缺失时可选拉 Tushare 作参照。

结论重点：哪些票、哪个周期对不上、占比、可能原因。

用法:
  from check_bar_raw_vs_final import compare_all_scopes_bar_raw_vs_final
  compare_all_scopes_bar_raw_vs_final()                     # 全市场
  compare_all_scopes_bar_raw_vs_final(stock_ids=['000001']) # 单票试跑
"""
from __future__ import annotations

import os
import time
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from decimal import Decimal, ROUND_HALF_UP
from types import SimpleNamespace
from typing import Dict, Iterable, List, Optional, Tuple

import pandas as pd
from sqlalchemy import text

from database.db_manager import DBManager
from utils.logger import setup_logger, log

SCOPES_DEFAULT = ['week', 'month', 'quarter', 'year']
RATE_LIMIT_SEC = 0.35
LOC_MAP = {
    'china.shenzhen': 'SZ',
    'china.shanghai': 'SH',
    'china.beijing': 'BJ',
}


def _q2(v) -> Decimal:
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return Decimal('0')
    return Decimal(str(v)).quantize(Decimal('0.01'), rounding=ROUND_HALF_UP)


def _norm_date(v) -> date:
    if isinstance(v, date) and not isinstance(v, datetime):
        return v
    return pd.to_datetime(v).date()


def _week_monday(d: date) -> date:
    return d - timedelta(days=d.weekday())


def _period_key(scope: str, d: date) -> str:
    if scope == 'week':
        return _week_monday(d).isoformat()
    if scope == 'month':
        return f'{d.year:04d}-{d.month:02d}'
    if scope == 'quarter':
        q = (d.month - 1) // 3 + 1
        return f'{d.year}-Q{q}'
    if scope == 'year':
        return str(d.year)
    raise ValueError(f'unsupported scope: {scope}')


def _ts_code(stock_id: str, location: Optional[str]) -> str:
    return f"{stock_id}.{LOC_MAP.get(location or '', 'SH')}"


def _load_bar_raw(db: DBManager, stock_id: str, scope: str) -> pd.DataFrame:
    sql = text("""
        SELECT trade_date, start_price, end_price, high_price, low_price, volume, amount
        FROM stock_bar_raw
        WHERE stock_id = :sid AND scope_type = :scope
        ORDER BY trade_date ASC
    """)
    with db.Session() as session:
        rows = session.execute(sql, {'sid': stock_id, 'scope': scope}).fetchall()
    if not rows:
        return pd.DataFrame()
    return pd.DataFrame(rows, columns=[
        'trade_date', 'open', 'close', 'high', 'low', 'volume', 'amount'
    ])


def _load_final(db: DBManager, stock_id: str, scope: str) -> pd.DataFrame:
    sql = text("""
        SELECT trade_date, start_price, end_price, high_price, low_price, volume, amount
        FROM stock_per_day_final
        WHERE stock_id = :sid AND scope_type = :scope
        ORDER BY trade_date ASC
    """)
    with db.Session() as session:
        rows = session.execute(sql, {'sid': stock_id, 'scope': scope}).fetchall()
    if not rows:
        return pd.DataFrame()
    return pd.DataFrame(rows, columns=[
        'trade_date', 'open', 'close', 'high', 'low', 'volume', 'amount'
    ])


def _index_by_period(df: pd.DataFrame, scope: str) -> Dict[str, dict]:
    out: Dict[str, dict] = {}
    if df is None or df.empty:
        return out
    for _, row in df.iterrows():
        d = _norm_date(row['trade_date'])
        key = _period_key(scope, d)
        if key not in out or d > _norm_date(out[key]['trade_date']):
            rec = row.to_dict()
            rec['trade_date'] = d
            out[key] = rec
    return out


def _df_from_tushare_ohlc(raw: pd.DataFrame) -> pd.DataFrame:
    if raw is None or raw.empty:
        return pd.DataFrame()
    df = raw.copy()
    col_map = {
        'open': 'open', 'high': 'high', 'low': 'low', 'close': 'close',
        'vol': 'volume', 'volume': 'volume', 'amount': 'amount',
        'trade_date': 'trade_date',
    }
    keep = {}
    for src, dst in col_map.items():
        if src in df.columns:
            keep[src] = dst
    df = df.rename(columns=keep)
    need = ['trade_date', 'open', 'close', 'high', 'low']
    if any(c not in df.columns for c in need):
        return pd.DataFrame()
    for c in ('volume', 'amount'):
        if c not in df.columns:
            df[c] = 0
    return df[need + ['volume', 'amount']]


def _agg_month_to_scope(month_df: pd.DataFrame, scope: str) -> pd.DataFrame:
    """用月线聚合成季/年（参照用，非权威）。"""
    if month_df.empty or scope not in ('quarter', 'year'):
        return pd.DataFrame()
    rows = []
    groups: Dict[str, List[dict]] = defaultdict(list)
    for _, row in month_df.iterrows():
        d = _norm_date(row['trade_date'])
        groups[_period_key(scope, d)].append({
            'trade_date': d,
            'open': row['open'],
            'close': row['close'],
            'high': row['high'],
            'low': row['low'],
            'volume': row.get('volume', 0) or 0,
            'amount': row.get('amount', 0) or 0,
        })
    for _, bars in sorted(groups.items()):
        bars = sorted(bars, key=lambda x: x['trade_date'])
        rows.append({
            'trade_date': bars[-1]['trade_date'],
            'open': bars[0]['open'],
            'close': bars[-1]['close'],
            'high': max(b['high'] for b in bars),
            'low': min(b['low'] for b in bars),
            'volume': sum(int(b['volume'] or 0) for b in bars),
            'amount': sum(int(b['amount'] or 0) for b in bars),
        })
    return pd.DataFrame(rows)


def _fetch_tushare_ref(
    ts,
    stock_id: str,
    location: Optional[str],
    scope: str,
    start: str = '19900101',
    end: Optional[str] = None,
) -> Tuple[pd.DataFrame, str]:
    """
    返回 (df, note)。
    week/month 直接拉；quarter/year 拉 month 再聚合。
    """
    end = end or date.today().strftime('%Y%m%d')
    symbol = _ts_code(stock_id, location)
    time.sleep(RATE_LIMIT_SEC)
    try:
        if scope in ('week', 'month'):
            raw = ts.fetch_qfq_by_scope(symbol, scope, start, end)
            return _df_from_tushare_ohlc(raw), f'tushare_{scope}'
        # quarter / year：Tushare 无直接接口，用月线聚合
        raw = ts.fetch_qfq_by_scope(symbol, 'month', start, end)
        month_df = _df_from_tushare_ohlc(raw)
        if month_df.empty:
            return pd.DataFrame(), 'tushare_month_empty'
        return _agg_month_to_scope(month_df, scope), f'tushare_month_agg_{scope}'
    except Exception as e:
        log.warning(f'[tushare] {stock_id}/{scope} 拉取失败: {e}')
        return pd.DataFrame(), f'tushare_error:{e}'


def _guess_reason(
    scope: str,
    bar_d: date,
    ref_d: date,
    bar_close: Decimal,
    ref_close: Decimal,
    ref_source: str,
) -> str:
    abs_diff = abs(bar_close - ref_close)
    if float(ref_close) < 0:
        return 'final_dirty_negative_price'
    if scope == 'week' and (bar_d.year < 2000 or ref_d.year < 2000):
        return 'final_pre2000_known_dirty'
    if abs_diff >= Decimal('1'):
        return 'close_diff_ge_1_possible_adj_or_wrong_agg'
    if abs_diff >= Decimal('0.1'):
        return 'close_diff_ge_0.1_adj_factor_or_period_boundary'
    if ref_source.startswith('tushare'):
        return 'close_diff_vs_tushare_calendar_or_qfq_rule'
    return 'close_diff_small_rounding_or_boundary'


def _compare_one_scope(
    bar_df: pd.DataFrame,
    ref_df: pd.DataFrame,
    scope: str,
    stock_id: str,
    ref_source: str,
    price_threshold: Decimal,
    since: Optional[date],
) -> dict:
    bi = _index_by_period(bar_df, scope)
    ri = _index_by_period(ref_df, scope)

    if since is not None:
        bi = {k: v for k, v in bi.items() if _norm_date(v['trade_date']) >= since}
        ri = {k: v for k, v in ri.items() if _norm_date(v['trade_date']) >= since}

    common = sorted(set(bi) & set(ri))
    only_bar = sorted(set(bi) - set(ri))
    only_ref = sorted(set(ri) - set(bi))

    ok = 0
    diffs = []
    reason_counter: Counter = Counter()

    for key in common:
        b, r = bi[key], ri[key]
        bc, rc = _q2(b['close']), _q2(r['close'])
        abs_diff = abs(bc - rc)
        if abs_diff >= price_threshold:
            reason = _guess_reason(
                scope, _norm_date(b['trade_date']), _norm_date(r['trade_date']),
                bc, rc, ref_source,
            )
            reason_counter[reason] += 1
            diffs.append({
                'stock_id': stock_id,
                'scope': scope,
                'period_key': key,
                'bar_date': _norm_date(b['trade_date']),
                'ref_date': _norm_date(r['trade_date']),
                'bar_close_2': float(bc),
                'ref_close_2': float(rc),
                'diff': float(bc - rc),
                'abs_diff': float(abs_diff),
                'ref_source': ref_source,
                'reason': reason,
            })
        else:
            ok += 1

    for key in only_bar:
        reason_counter['only_in_bar_raw'] += 1
        diffs.append({
            'stock_id': stock_id,
            'scope': scope,
            'period_key': key,
            'bar_date': _norm_date(bi[key]['trade_date']),
            'ref_date': '',
            'bar_close_2': float(_q2(bi[key]['close'])),
            'ref_close_2': '',
            'diff': '',
            'abs_diff': '',
            'ref_source': ref_source,
            'reason': 'only_in_bar_raw',
        })
    for key in only_ref:
        reason_counter['only_in_ref'] += 1
        diffs.append({
            'stock_id': stock_id,
            'scope': scope,
            'period_key': key,
            'bar_date': '',
            'ref_date': _norm_date(ri[key]['trade_date']),
            'bar_close_2': '',
            'ref_close_2': float(_q2(ri[key]['close'])),
            'diff': '',
            'abs_diff': '',
            'ref_source': ref_source,
            'reason': 'only_in_ref',
        })

    # 状态：有 close 差异或仅一侧有（条数差>5%）算 DIFF；仅覆盖不全但 close 全对算 PARTIAL_PASS
    close_diff_n = sum(1 for d in diffs if d['reason'] not in ('only_in_bar_raw', 'only_in_ref'))
    coverage_gap = len(only_bar) + len(only_ref)
    if not bi:
        status = 'SKIP_NO_BAR'
    elif not ri:
        status = 'SKIP_NO_REF'
    elif close_diff_n > 0:
        status = 'DIFF'
    elif coverage_gap > 0:
        status = 'PARTIAL_PASS'
    else:
        status = 'PASS'

    top_reason = reason_counter.most_common(1)[0][0] if reason_counter else ''
    return {
        'stock_id': stock_id,
        'scope': scope,
        'status': status,
        'bar_n': len(bi),
        'ref_n': len(ri),
        'aligned': len(common),
        'ok': ok,
        'close_diff': close_diff_n,
        'only_bar': len(only_bar),
        'only_ref': len(only_ref),
        'ref_source': ref_source,
        'top_reason': top_reason,
        'reasons': dict(reason_counter),
        'diffs': diffs,
    }


def compare_all_scopes_bar_raw_vs_final(
    stock_ids: Optional[Iterable[str]] = None,
    scopes: Optional[List[str]] = None,
    price_threshold: float = 0.02,
    week_since: str = '2000-01-01',
    use_tushare_fallback: bool = True,
    tushare_when_final_empty_only: bool = True,
    max_stocks: Optional[int] = None,
):
    """
    遍历 A 股，对比 stock_bar_raw 与 stock_per_day_final（不足时可选 Tushare）。

    :param stock_ids: 指定股票；None=未退市全市场
    :param scopes: 默认 week/month/quarter/year
    :param price_threshold: 收盘价取 2 位后的绝对差阈值（元）
    :param week_since: 周线对拍起始日（避开 final 1991~1999 脏段）
    :param use_tushare_fallback: final 无数据时是否拉 Tushare
    :param tushare_when_final_empty_only: True=仅 final 空才拉；False=final 对齐覆盖过低也补拉
    :param max_stocks: 最多处理只数（试跑用）
    """
    setup_logger()
    scopes = list(scopes or SCOPES_DEFAULT)
    thr = Decimal(str(price_threshold))
    week_since_d = _norm_date(week_since) if week_since else None

    db = DBManager()
    ts = None
    if use_tushare_fallback:
        from datasource.tushare_client import TushareService
        ts = TushareService()

    if stock_ids:
        id_set = {str(s) for s in stock_ids}
        stock_list = [
            s for s in db.get_stock_id_list_all()
            if s.stock_id in id_set
        ]
        # 允许不在 basic 表的试跑 id
        found = {s.stock_id for s in stock_list}
        for sid in id_set - found:
            stock_list.append(SimpleNamespace(stock_id=sid, location=None, launch_date=None))
    else:
        stock_list = list(db.get_stock_id_list_all())

    if max_stocks is not None:
        stock_list = stock_list[: max(0, int(max_stocks))]

    log.info('=' * 70)
    log.info(
        f'全市场 bar_raw vs final 对拍开始 stocks={len(stock_list)} '
        f'scopes={scopes} thr={price_threshold} week_since={week_since}'
    )
    log.info('=' * 70)

    summaries: List[dict] = []
    all_diffs: List[dict] = []
    fail_index: Dict[Tuple[str, str], dict] = {}

    for i, stock in enumerate(stock_list, 1):
        stock_id = stock.stock_id
        location = getattr(stock, 'location', None)
        if i % 100 == 0 or i == 1:
            log.info(f'进度 {i}/{len(stock_list)} stock={stock_id}')

        for scope in scopes:
            try:
                bar_df = _load_bar_raw(db, stock_id, scope)
                if bar_df.empty:
                    summaries.append({
                        'stock_id': stock_id, 'scope': scope, 'status': 'SKIP_NO_BAR',
                        'bar_n': 0, 'ref_n': 0, 'aligned': 0, 'ok': 0, 'close_diff': 0,
                        'only_bar': 0, 'only_ref': 0, 'ref_source': '', 'top_reason': 'no_bar_raw',
                    })
                    continue

                final_df = _load_final(db, stock_id, scope)
                ref_df = final_df
                ref_source = 'final'

                need_ts = False
                if final_df.empty:
                    need_ts = bool(use_tushare_fallback and ts is not None)
                elif not tushare_when_final_empty_only and use_tushare_fallback and ts is not None:
                    # final 覆盖过低：对齐键数 / bar 键数 < 30%
                    bi = _index_by_period(bar_df, scope)
                    ri = _index_by_period(final_df, scope)
                    if bi and len(set(bi) & set(ri)) / len(bi) < 0.3:
                        need_ts = True

                if need_ts:
                    ts_df, note = _fetch_tushare_ref(ts, stock_id, location, scope)
                    if not ts_df.empty:
                        ref_df = ts_df
                        ref_source = note
                    elif final_df.empty:
                        summaries.append({
                            'stock_id': stock_id, 'scope': scope, 'status': 'SKIP_NO_REF',
                            'bar_n': len(bar_df), 'ref_n': 0, 'aligned': 0, 'ok': 0,
                            'close_diff': 0, 'only_bar': 0, 'only_ref': 0,
                            'ref_source': note, 'top_reason': 'no_final_nor_tushare',
                        })
                        continue

                since = week_since_d if scope == 'week' else None
                result = _compare_one_scope(
                    bar_df, ref_df, scope, stock_id, ref_source, thr, since,
                )
                row = {k: result[k] for k in (
                    'stock_id', 'scope', 'status', 'bar_n', 'ref_n', 'aligned',
                    'ok', 'close_diff', 'only_bar', 'only_ref', 'ref_source', 'top_reason',
                )}
                summaries.append(row)
                if result['diffs']:
                    all_diffs.extend(result['diffs'])
                if result['status'] == 'DIFF':
                    fail_index[(stock_id, scope)] = row
            except Exception as e:
                log.error(f'对拍失败 {stock_id}/{scope}: {e}')
                summaries.append({
                    'stock_id': stock_id, 'scope': scope, 'status': 'ERROR',
                    'bar_n': 0, 'ref_n': 0, 'aligned': 0, 'ok': 0, 'close_diff': 0,
                    'only_bar': 0, 'only_ref': 0, 'ref_source': '', 'top_reason': str(e)[:120],
                })

    return _write_and_print_conclusion(summaries, all_diffs, fail_index, scopes, price_threshold)


def _write_and_print_conclusion(
    summaries: List[dict],
    all_diffs: List[dict],
    fail_index: Dict[Tuple[str, str], dict],
    scopes: List[str],
    price_threshold: float,
) -> dict:
    root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
    out_dir = os.path.join(root, 'doc')
    os.makedirs(out_dir, exist_ok=True)
    ts = datetime.now().strftime('%Y%m%d_%H%M%S')
    summary_path = os.path.join(out_dir, f'bar_raw_vs_final_summary_{ts}.csv')
    diff_path = os.path.join(out_dir, f'bar_raw_vs_final_diff_{ts}.csv')
    fail_path = os.path.join(out_dir, f'bar_raw_vs_final_fail_{ts}.csv')

    sdf = pd.DataFrame(summaries)
    sdf.to_csv(summary_path, index=False, encoding='utf-8-sig')
    if all_diffs:
        pd.DataFrame(all_diffs).to_csv(diff_path, index=False, encoding='utf-8-sig')
    if fail_index:
        pd.DataFrame(list(fail_index.values())).to_csv(fail_path, index=False, encoding='utf-8-sig')

    log.info('')
    log.info('=' * 70)
    log.info('  对拍结论（重点看 DIFF 票 + 周期 + 原因）')
    log.info('=' * 70)
    log.info(f'  收盘价阈值: |Δclose|≥{price_threshold} 元（双方先取 2 位小数）')

    by_scope_status: Dict[str, Counter] = defaultdict(Counter)
    for r in summaries:
        by_scope_status[r['scope']][r['status']] += 1

    for scope in scopes:
        c = by_scope_status.get(scope, Counter())
        total = sum(c.values()) or 1
        diff_n = c.get('DIFF', 0)
        pass_n = c.get('PASS', 0) + c.get('PARTIAL_PASS', 0)
        skip_n = c.get('SKIP_NO_BAR', 0) + c.get('SKIP_NO_REF', 0)
        log.info('-' * 70)
        log.info(
            f'  [{scope}] 股票数={total}  '
            f'PASS/PARTIAL={pass_n}({pass_n/total:.1%})  '
            f'DIFF={diff_n}({diff_n/total:.1%})  '
            f'SKIP={skip_n}({skip_n/total:.1%})  '
            f'ERROR={c.get("ERROR", 0)}'
        )

    # 失败票清单（按周期）
    fails = [r for r in summaries if r['status'] == 'DIFF']
    log.info('-' * 70)
    log.info(f'  DIFF 明细条数(票×周期): {len(fails)}')
    reason_all = Counter()
    for d in all_diffs:
        if d.get('reason'):
            reason_all[d['reason']] += 1
    if reason_all:
        log.info('  差异原因分布（全市场明细行）:')
        for reason, n in reason_all.most_common(15):
            log.info(f'    {reason}: {n}')

    # 每个周期打印最多 30 只 DIFF 票
    for scope in scopes:
        scope_fails = [r for r in fails if r['scope'] == scope]
        if not scope_fails:
            continue
        log.info('-' * 70)
        log.info(f'  [{scope}] 对不上的股票 TOP（最多 30）:')
        scope_fails_sorted = sorted(
            scope_fails,
            key=lambda x: (x.get('close_diff') or 0) + (x.get('only_bar') or 0),
            reverse=True,
        )
        for r in scope_fails_sorted[:30]:
            log.info(
                f"    {r['stock_id']}  aligned={r['aligned']} ok={r['ok']} "
                f"close_diff={r['close_diff']} only_bar={r['only_bar']} "
                f"only_ref={r['only_ref']} ref={r['ref_source']} "
                f"reason≈{r['top_reason']}"
            )

    log.info('-' * 70)
    log.info('  可能原因说明:')
    log.info('    final_pre2000_known_dirty / final_dirty_negative_price')
    log.info('      → 旧表 week 脏段，可用 align_final_week_from_bar_raw 覆盖')
    log.info('    close_diff_*_adj_factor_or_period_boundary')
    log.info('      → 复权因子版本/期末交易日对齐差异（自然周 vs 交易所周）')
    log.info('    only_in_bar_raw / only_in_ref')
    log.info('      → 覆盖区间不一致（final 缺周期，或部分停牌边界）')
    log.info('    close_diff_vs_tushare_*')
    log.info('      → 与 Tushare 周月接口日历/复权规则不完全一致（参照，非证明库错）')
    log.info('    no_bar_raw')
    log.info('      → 该票尚未聚合进 stock_bar_raw，先跑 Java aggregate')
    log.info('-' * 70)
    log.info(f'  汇总 CSV: {summary_path}')
    if all_diffs:
        log.info(f'  差异明细: {diff_path}')
    if fail_index:
        log.info(f'  DIFF 票表: {fail_path}')
    log.info('=' * 70)

    return {
        'summary_csv': summary_path,
        'diff_csv': diff_path if all_diffs else None,
        'fail_csv': fail_path if fail_index else None,
        'summaries': summaries,
        'fail_count': len(fails),
    }


if __name__ == '__main__':
    # 试跑单票；全市场去掉 stock_ids / max_stocks
    compare_all_scopes_bar_raw_vs_final(
        stock_ids=['000001'],
        price_threshold=0.02,
    )
