# -*- coding: utf-8 -*-
import time

import pymysql

conn = pymysql.connect(
    host="localhost",
    user="root",
    password="51804991",
    database="nb_stock",
    charset="utf8mb4",
)
cur = conn.cursor()

print("=== INDEXES stock_per_day_final ===")
cur.execute("SHOW INDEX FROM stock_per_day_final")
for r in cur.fetchall():
    print(r)

sql = (
    "EXPLAIN SELECT * FROM stock_per_day_final "
    "WHERE stock_id=%s AND scope_type=%s AND trade_date<=%s "
    "ORDER BY trade_date DESC LIMIT %s"
)
cur.execute(sql, ("000001", "day", "2030-01-01 00:00:00", 180))
cols = [d[0] for d in cur.description]
print("=== EXPLAIN ===")
for r in cur.fetchall():
    print(dict(zip(cols, r)))

t0 = time.perf_counter()
cur.execute(
    "SELECT * FROM stock_per_day_final "
    "WHERE stock_id=%s AND scope_type=%s AND trade_date<=%s "
    "ORDER BY trade_date DESC LIMIT %s",
    ("000001", "day", "2030-01-01 00:00:00", 180),
)
rows = cur.fetchall()
t1 = time.perf_counter()
print(f"query rows={len(rows)} elapsed_ms={(t1 - t0) * 1000:.2f}")

cur.execute(
    "SELECT COUNT(*) FROM stock_per_day_final WHERE stock_id=%s AND scope_type=%s",
    ("000001", "day"),
)
print("000001 day bars:", cur.fetchone()[0])
cur.execute("SELECT COUNT(*) FROM stock_per_day_final")
print("table total rows:", cur.fetchone()[0])

# better index shape check via EXPLAIN with forced order
print("=== hypothetical better key (stock_id, scope_type, trade_date) note ===")
print("current UK is (stock_id, trade_date, scope_type); query filters scope after trade_date col")

conn.close()
