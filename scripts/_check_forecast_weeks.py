# -*- coding: utf-8 -*-
import pymysql

conn = pymysql.connect(
    host="127.0.0.1", user="root", password="51804991",
    database="nb_stock", charset="utf8mb4",
)
cur = conn.cursor()
cur.execute(
    """
    SELECT DATE(traceback_time) d, COUNT(*) c
    FROM forecast_result
    WHERE strategy_id='S1' AND traceback_time>='2025-05-01' AND traceback_time<'2025-06-15'
    GROUP BY DATE(traceback_time) ORDER BY d
    """
)
print("around 2025-05:", cur.fetchall())
cur.execute(
    """
    SELECT DATE(traceback_time) d, COUNT(*) c
    FROM forecast_result WHERE strategy_id='S1'
    GROUP BY DATE(traceback_time) ORDER BY d DESC LIMIT 20
    """
)
print("latest:", cur.fetchall())
cur.execute(
    """
    SELECT DISTINCT DATE_FORMAT(traceback_time, '%%Y-%%m-%%d') as week_date
    FROM forecast_result
    ORDER BY week_date DESC
    LIMIT 52
    """
)
rows = [r[0] for r in cur.fetchall()]
print("api-like top52 count", len(rows), "min", rows[-1] if rows else None, "max", rows[0] if rows else None)
print("has <=2025-05-30 in top52?", any(r <= "2025-05-30" for r in rows))
# how many distinct weeks total
cur.execute("SELECT COUNT(DISTINCT DATE(traceback_time)) FROM forecast_result")
print("distinct weeks total", cur.fetchone())
conn.close()
