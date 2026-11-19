"""
用 stock_bar_raw(week,qfq) 对齐覆盖 stock_per_day_final(week)。

根因（000001）：
  - 2000 年起 final week 已与当前前复权一致
  - 1991~1999 final week 为历史脏数据（大量负收盘价 / 错误尺度），
    不能作为金标准；应以 bar_raw week 为准回写。

用法:
  from align_final_week_from_bar_raw import align_final_week
  align_final_week('000001')
"""
from __future__ import annotations

import pandas as pd
from sqlalchemy import text

from database.db_manager import DBManager
from utils.logger import setup_logger, log


def align_final_week(stock_id: str = '000001', before_date: str = None) -> dict:
    """
    将 stock_bar_raw week 写回 stock_per_day_final week。
    :param before_date: 若指定 (YYYY-MM-DD)，只覆盖该日之前的 final week；
                        None=全量用 bar_raw week 替换该股全部 week。
    """
    setup_logger()
    db = DBManager()

    with db.Session() as session:
        # 读 bar_raw week
        rows = session.execute(text("""
            SELECT trade_date, amount, volume,
                   start_price, end_price, high_price, low_price,
                   change_price, change_percent, turnover_ratio
            FROM stock_bar_raw
            WHERE stock_id = :sid AND scope_type = 'week'
            ORDER BY trade_date
        """), {'sid': stock_id}).fetchall()

        if not rows:
            log.error(f"{stock_id} stock_bar_raw 无 week 数据，请先跑周聚合")
            return {'written': 0}

        cols = ['trade_date', 'amount', 'volume', 'start_price', 'end_price',
                'high_price', 'low_price', 'change_price', 'change_percent',
                'turnover_ratio']
        df = pd.DataFrame(rows, columns=cols)
        if before_date:
            df = df[pd.to_datetime(df['trade_date']) < pd.to_datetime(before_date)]
            log.info(f"仅对齐 trade_date < {before_date}: {len(df)} 周")
        else:
            log.info(f"全量对齐 week: {len(df)} 周")

        if df.empty:
            return {'written': 0}

        # 删掉将被覆盖的 final week（全量或 before_date 前）
        if before_date:
            deleted = session.execute(text("""
                DELETE FROM stock_per_day_final
                WHERE stock_id = :sid AND scope_type = 'week'
                  AND trade_date < :bd
            """), {'sid': stock_id, 'bd': before_date}).rowcount
        else:
            deleted = session.execute(text("""
                DELETE FROM stock_per_day_final
                WHERE stock_id = :sid AND scope_type = 'week'
            """), {'sid': stock_id}).rowcount
        session.commit()
        log.info(f"已删除 final week {deleted} 行")

    # upsert 写入（用现成批量接口）
    n = db.batch_upsert_tushare_data(df, scope_type='week', stock_id=stock_id)
    log.info(f"已写入 final week ~{n} (from bar_raw), stock={stock_id}")
    return {'deleted': deleted, 'written': n, 'rows': len(df)}


if __name__ == '__main__':
    # 1991~1999 脏段；2000 起本已一致。用 before_date 只修脏段更稳妥。
    # 若要对齐全部周线，改为 align_final_week('000001')
    align_final_week('000001', before_date='2000-01-01')
