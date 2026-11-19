"""
用 stock_bar_raw(day,raw) + stock_adj_factor 按与 Java 相同规则聚合周线，
再与 stock_per_day_final(scope=week) 对拍。

用法（main 或）:
  from check_week_vs_final import compare_week_with_final
  compare_week_with_final(stock_id='000001')
"""
from __future__ import annotations

import os
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from decimal import Decimal, ROUND_HALF_UP
from typing import Dict, List, Optional, Tuple

import pandas as pd
from sqlalchemy import text

from database.db_manager import DBManager
from utils.logger import setup_logger, log


def _q(v) -> Decimal:
    """库内精度：6 位小数（与 Java 周聚合落库一致）"""
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return Decimal('0')
    return Decimal(str(v)).quantize(Decimal('0.000001'), rounding=ROUND_HALF_UP)


def _q2(v) -> Decimal:
    """对拍/展示用：再取 2 位小数，不改库内值"""
    return _q(v).quantize(Decimal('0.01'), rounding=ROUND_HALF_UP)


def _to_qfq(raw: Decimal, f_day: Optional[Decimal], f_latest: Decimal) -> Decimal:
    if f_day is None or f_latest == 0:
        return _q(raw)
    return (raw * f_day / f_latest).quantize(Decimal('0.000001'), rounding=ROUND_HALF_UP)


def _week_monday(d: date) -> date:
    return d - timedelta(days=d.weekday())  # Mon=0


def _load_day_raw(db: DBManager, stock_id: str) -> pd.DataFrame:
    sql = text("""
        SELECT trade_date, start_price, end_price, high_price, low_price,
               volume, amount, turnover_ratio
        FROM stock_bar_raw
        WHERE stock_id = :sid AND scope_type = 'day' AND price_type = 'raw'
        ORDER BY trade_date ASC
    """)
    with db.Session() as session:
        rows = session.execute(sql, {'sid': stock_id}).fetchall()
    if not rows:
        return pd.DataFrame()
    return pd.DataFrame(rows, columns=[
        'trade_date', 'open', 'close', 'high', 'low', 'volume', 'amount', 'turnover'
    ])


def _load_adj_factor(db: DBManager, stock_id: str) -> Dict[date, Decimal]:
    sql = text("""
        SELECT trade_date, adj_factor
        FROM stock_adj_factor
        WHERE stock_id = :sid
        ORDER BY trade_date ASC
    """)
    with db.Session() as session:
        rows = session.execute(sql, {'sid': stock_id}).fetchall()
    out: Dict[date, Decimal] = {}
    for td, af in rows:
        if hasattr(td, 'date'):
            td = td.date() if not isinstance(td, date) else td
        elif isinstance(td, datetime):
            td = td.date()
        out[td] = _q(af)
    return out


def _load_final_week(db: DBManager, stock_id: str) -> pd.DataFrame:
    sql = text("""
        SELECT trade_date, start_price, end_price, high_price, low_price,
               volume, amount
        FROM stock_per_day_final
        WHERE stock_id = :sid AND scope_type = 'week'
        ORDER BY trade_date ASC
    """)
    with db.Session() as session:
        rows = session.execute(sql, {'sid': stock_id}).fetchall()
    if not rows:
        return pd.DataFrame()
    return pd.DataFrame(rows, columns=[
        'trade_date', 'open', 'close', 'high', 'low', 'volume', 'amount'
    ])


def _load_bar_raw_week(db: DBManager, stock_id: str) -> pd.DataFrame:
    """若 Java 已写入 stock_bar_raw week，可一并对比"""
    sql = text("""
        SELECT trade_date, start_price, end_price, high_price, low_price,
               volume, amount
        FROM stock_bar_raw
        WHERE stock_id = :sid AND scope_type = 'week'
        ORDER BY trade_date ASC
    """)
    with db.Session() as session:
        rows = session.execute(sql, {'sid': stock_id}).fetchall()
    if not rows:
        return pd.DataFrame()
    return pd.DataFrame(rows, columns=[
        'trade_date', 'open', 'close', 'high', 'low', 'volume', 'amount'
    ])


def aggregate_week_from_raw(
    day_df: pd.DataFrame,
    factors: Dict[date, Decimal],
) -> pd.DataFrame:
    """与 Java WeekBarAggregateService 同口径：自然周，trade_date=周内最后交易日，qfq=raw*f_d/f_latest"""
    if day_df.empty:
        return pd.DataFrame()

    f_latest = max(factors.values()) if factors else Decimal('1')
    day_df = day_df.copy()
    day_df['d'] = pd.to_datetime(day_df['trade_date']).dt.date

    groups: Dict[date, List] = defaultdict(list)
    for _, row in day_df.iterrows():
        groups[_week_monday(row['d'])].append(row)

    rows = []
    for _, bars in sorted(groups.items(), key=lambda x: x[0]):
        bars = sorted(bars, key=lambda r: r['d'])
        first, last = bars[0], bars[-1]
        f_first = factors.get(first['d'])
        f_last = factors.get(last['d'])

        open_q = _to_qfq(_q(first['open']), f_first, f_latest)
        close_q = _to_qfq(_q(last['close']), f_last, f_latest)
        high_q = max(_to_qfq(_q(b['high']), factors.get(b['d']), f_latest) for b in bars)
        low_q = min(_to_qfq(_q(b['low']), factors.get(b['d']), f_latest) for b in bars)
        vol = sum(int(b['volume'] or 0) for b in bars)
        amt = sum(int(b['amount'] or 0) for b in bars)

        rows.append({
            'trade_date': last['d'],
            'open': open_q,
            'close': close_q,
            'high': high_q,
            'low': low_q,
            'volume': vol,
            'amount': amt,
        })
    return pd.DataFrame(rows)


def _norm_date(v) -> date:
    if isinstance(v, date) and not isinstance(v, datetime):
        return v
    return pd.to_datetime(v).date()


def _align_by_week(
    left: pd.DataFrame,
    right: pd.DataFrame,
) -> List[Tuple[date, date, dict, dict]]:
    """
    按自然周对齐：同一周的左右各取一根（用该周最后交易日）。
    返回 (left_date, right_date, left_row, right_row)
    """
    if left.empty or right.empty:
        return []

    def index_by_monday(df: pd.DataFrame) -> Dict[date, dict]:
        out = {}
        for _, row in df.iterrows():
            d = _norm_date(row['trade_date'])
            m = _week_monday(d)
            # 同一周多根时保留日期更大的
            if m not in out or d > _norm_date(out[m]['trade_date']):
                out[m] = row.to_dict()
                out[m]['trade_date'] = d
        return out

    li = index_by_monday(left)
    ri = index_by_monday(right)
    common = sorted(set(li.keys()) & set(ri.keys()))
    return [
        (_norm_date(li[m]['trade_date']), _norm_date(ri[m]['trade_date']), li[m], ri[m])
        for m in common
    ]


def _diff_tag(final_close: float, abs_diff: float) -> str:
    if final_close < 0:
        return 'final_negative'
    if abs_diff >= 1.0:
        return 'diff_ge_1'
    if abs_diff >= 0.1:
        return 'diff_ge_0.1'
    return 'diff_small'


def _export_diff_csv(stock_id: str, diff_rows: List[dict]) -> str:
    """按日期写出全部差异明细，返回文件路径"""
    root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
    out_dir = os.path.join(root, 'doc')
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, f'week_vs_final_diff_{stock_id}.csv')
    # 排查用按日期升序
    rows = sorted(diff_rows, key=lambda r: r['agg_date'])
    df = pd.DataFrame(rows)
    df.to_csv(path, index=False, encoding='utf-8-sig')
    return path


def compare_week_with_final(
    stock_id: str = '000001',
    price_threshold: float = 0.02,
    also_compare_bar_raw_week: bool = True,
    dump_all_diffs: bool = True,
):
    """
    对拍：本地 raw 聚合周线 vs stock_per_day_final(week)
    库内价格按 6 位；与 final 比较时双方先取 2 位再判阈值。
    :param price_threshold: 取 2 位后的收盘价绝对差超过该值记为不一致（元）
    :param dump_all_diffs: 将全部差异日期写 CSV，并在日志打印日期清单
    """
    setup_logger()
    db = DBManager()
    thr = Decimal(str(price_threshold))

    log.info(f"========== 周线对拍开始 stock={stock_id} ==========")

    day_df = _load_day_raw(db, stock_id)
    factors = _load_adj_factor(db, stock_id)
    final_df = _load_final_week(db, stock_id)
    bar_week_df = _load_bar_raw_week(db, stock_id) if also_compare_bar_raw_week else pd.DataFrame()

    log.info(f"day raw 条数: {len(day_df)}")
    log.info(f"adj_factor 条数: {len(factors)}")
    log.info(f"stock_per_day_final week 条数: {len(final_df)}")
    log.info(f"stock_bar_raw week 条数: {len(bar_week_df)}")

    if day_df.empty:
        log.error("stock_bar_raw 无 day/raw 数据，请先 dig_day_raw")
        return
    if not factors:
        log.error("stock_adj_factor 无数据，请先 dig_adj_factor")
        return
    if final_df.empty:
        log.error("stock_per_day_final 无 week 数据，无法对拍")
        return

    agg_df = aggregate_week_from_raw(day_df, factors)
    log.info(f"聚合得到周线条数: {len(agg_df)}")

    pairs = _align_by_week(agg_df, final_df)
    log.info(f"按自然周对齐成功: {len(pairs)} 周")

    agg_mondays = {_week_monday(_norm_date(r['trade_date'])) for _, r in agg_df.iterrows()}
    final_mondays = {_week_monday(_norm_date(r['trade_date'])) for _, r in final_df.iterrows()}
    only_agg_n = len(agg_mondays - final_mondays)
    only_final_n = len(final_mondays - agg_mondays)

    # vs final：双方都先取 2 位再比（库内 bar_raw 仍是 6 位）
    diff_rows = []
    ok = 0
    for ld, rd, lr, rr in pairs:
        c1 = _q2(lr['close'])
        c2 = _q2(rr['close'])
        abs_diff = abs(c1 - c2)
        if abs_diff >= thr:
            fc = float(c2)
            ad = float(abs_diff)
            diff_rows.append({
                'stock_id': stock_id,
                'agg_date': ld,
                'final_date': rd,
                'week_monday': _week_monday(ld),
                'agg_close_6': float(_q(lr['close'])),
                'agg_close_2': float(c1),
                'final_close_2': fc,
                'diff': float(c1 - c2),
                'abs_diff': ad,
                'agg_open_2': float(_q2(lr['open'])),
                'final_open_2': float(_q2(rr['open'])),
                'tag': _diff_tag(fc, ad),
            })
        else:
            ok += 1

    log.info("")
    log.info("=" * 60)
    log.info(f"  聚合周线 vs stock_per_day_final(week)  stock={stock_id}")
    log.info("=" * 60)
    log.info(f"  对齐周数:     {len(pairs)}")
    log.info(f"  close 一致:   {ok}  (对拍取 2 位小数，阈值 {price_threshold} 元)")
    log.info(f"  close 差异:   {len(diff_rows)}")
    log.info(f"  仅聚合有:     {only_agg_n} 周")
    log.info(f"  仅 final 有:  {only_final_n} 周")
    log.info(f"  最新因子 f_T: {max(factors.values())}")

    csv_path = None
    if diff_rows:
        by_year = Counter(r['agg_date'].year for r in diff_rows)
        by_tag = Counter(r['tag'] for r in diff_rows)
        dates_sorted = sorted(diff_rows, key=lambda r: r['agg_date'])
        log.info("-" * 60)
        log.info(
            f"  差异日期跨度: {dates_sorted[0]['agg_date']} ~ {dates_sorted[-1]['agg_date']}"
        )
        log.info("  按年分布:")
        for y in sorted(by_year):
            log.info(f"    {y}: {by_year[y]} 周")
        log.info("  按类型分布:")
        for t, n in by_tag.most_common():
            log.info(f"    {t}: {n}")

        # TOP20 按 |diff|
        top = sorted(diff_rows, key=lambda x: abs(x['diff']), reverse=True)
        log.info("-" * 60)
        log.info("  差异 TOP 20 (|diff|):")
        for row in top[:20]:
            log.info(
                f"    {row['agg_date']}/{row['final_date']}  "
                f"agg6={row['agg_close_6']:.6f} agg2={row['agg_close_2']:.2f} "
                f"final2={row['final_close_2']:.2f} diff={row['diff']:+.2f} "
                f"tag={row['tag']}"
            )

        if dump_all_diffs:
            csv_path = _export_diff_csv(stock_id, diff_rows)
            log.info("-" * 60)
            log.info(f"  全部差异已写入: {csv_path}")
            log.info("  差异日期清单 (agg_date, final_close_2, diff):")
            for row in dates_sorted:
                log.info(
                    f"    {row['agg_date']}  final={row['final_close_2']:.2f}  "
                    f"agg2={row['agg_close_2']:.2f}  diff={row['diff']:+.2f}  {row['tag']}"
                )
    else:
        log.info("  close 全部在阈值内一致")

    # vs bar_raw week：双方库内同为 6 位，按 6 位比
    if not bar_week_df.empty:
        pairs2 = _align_by_week(agg_df, bar_week_df)
        d2 = 0
        for _, _, lr, rr in pairs2:
            if abs(_q(lr['close']) - _q(rr['close'])) >= Decimal('0.000001'):
                d2 += 1
        log.info("-" * 60)
        log.info(f"  聚合周线 vs stock_bar_raw(week): 对齐 {len(pairs2)}，close 差异 {d2} (6位精度)")
        if d2 == 0 and pairs2:
            log.info("  Python 聚合与 Java 写入周线一致")

    log.info("=" * 60)
    return {
        'aligned': len(pairs),
        'ok': ok,
        'diff': len(diff_rows),
        'only_agg_weeks': only_agg_n,
        'only_final_weeks': only_final_n,
        'diff_details': diff_rows,
        'diff_csv': csv_path,
    }


if __name__ == '__main__':
    compare_week_with_final('000001', price_threshold=0.01)

