# -*- coding: utf-8 -*-
"""Verify week(qfq) close == day(raw) close * f_d / f_latest."""
import pymysql
from decimal import Decimal, ROUND_HALF_UP

conn = pymysql.connect(
    host="127.0.0.1", user="root", password="51804991",
    database="nb_stock", charset="utf8mb4",
)
cur = conn.cursor()

sid = "000001"
d = "2025-11-28"

cur.execute(
    "SELECT end_price FROM stock_bar_raw WHERE stock_id=%s AND scope_type='day' AND price_type='raw' AND trade_date=%s",
    (sid, d),
)
day_raw = Decimal(str(cur.fetchone()[0]))
cur.execute(
    "SELECT end_price, price_type FROM stock_bar_raw WHERE stock_id=%s AND scope_type='week' AND trade_date=%s",
    (sid, d),
)
week_row = cur.fetchone()
week_qfq = Decimal(str(week_row[0]))
cur.execute(
    "SELECT adj_factor FROM stock_adj_factor WHERE stock_id=%s AND trade_date=%s",
    (sid, d),
)
f_day = Decimal(str(cur.fetchone()[0]))
cur.execute(
    "SELECT adj_factor FROM stock_adj_factor WHERE stock_id=%s ORDER BY trade_date DESC LIMIT 1",
    (sid,),
)
f_latest = Decimal(str(cur.fetchone()[0]))
expected = (day_raw * f_day / f_latest).quantize(Decimal("0.000001"), rounding=ROUND_HALF_UP)

print(f"stock={sid} date={d}")
print(f"  day.raw.end   = {day_raw}")
print(f"  week.{week_row[1]}.end = {week_qfq}")
print(f"  f_day={f_day}  f_latest={f_latest}")
print(f"  expected_qfq  = {expected}  (raw * f_day / f_latest)")
print(f"  |week-expected| = {abs(week_qfq - expected)}")

# How many Fridays for 000001 where week != expected (tol 0.001)
cur.execute(
    """
    SELECT COUNT(*) AS total,
           SUM(CASE WHEN ABS(w.end_price - ROUND(d.end_price * a.adj_factor / (
                SELECT adj_factor FROM stock_adj_factor WHERE stock_id=w.stock_id ORDER BY trade_date DESC LIMIT 1
           ), 6)) > 0.001 THEN 1 ELSE 0 END) AS bad
    FROM stock_bar_raw w
    JOIN stock_bar_raw d
      ON d.stock_id=w.stock_id AND d.trade_date=w.trade_date
     AND d.scope_type='day' AND d.price_type='raw'
    JOIN stock_adj_factor a
      ON a.stock_id=w.stock_id AND a.trade_date=w.trade_date
    WHERE w.stock_id=%s AND w.scope_type='week' AND w.price_type='qfq'
    """,
    (sid,),
)
print("000001 week vs formula:", cur.fetchone())

# Direct raw compare (user's apples-oranges): how many differ by >0.01
cur.execute(
    """
    SELECT COUNT(*) FROM stock_bar_raw w
    JOIN stock_bar_raw d
      ON d.stock_id=w.stock_id AND d.trade_date=w.trade_date
     AND d.scope_type='day' AND d.price_type='raw'
    WHERE w.stock_id=%s AND w.scope_type='week'
      AND ABS(w.end_price - d.end_price) > 0.01
    """,
    (sid,),
)
print("000001 week vs day.raw direct >0.01:", cur.fetchone()[0])

conn.close()
