import pymysql
c=pymysql.connect(host="127.0.0.1",user="root",password="51804991",database="nb_stock",charset="utf8mb4")
cur=c.cursor()
cur.execute("SELECT price_type, COUNT(*) FROM stock_bar_raw WHERE scope_type='day' GROUP BY price_type")
print("day types", cur.fetchall())
cur.execute("SELECT end_price FROM stock_bar_raw WHERE stock_id='688188' AND scope_type='day' AND price_type='qfq' AND trade_date<='2025-06-13' ORDER BY trade_date DESC LIMIT 1")
print("688188 day qfq", cur.fetchone())
cur.execute("SELECT end_price FROM stock_bar_raw WHERE stock_id='688188' AND scope_type='day' AND price_type='raw' AND trade_date<='2025-06-13' ORDER BY trade_date DESC LIMIT 1")
print("688188 day raw", cur.fetchone())
cur.execute("SELECT end_price FROM stock_bar_raw WHERE stock_id='688188' AND scope_type='week' AND price_type='qfq' AND trade_date<='2025-06-13' ORDER BY trade_date DESC LIMIT 1")
print("688188 week qfq last", cur.fetchone())
cur.execute("""
SELECT AVG(end_price) FROM (
  SELECT end_price FROM stock_bar_raw WHERE stock_id='688188' AND scope_type='week' AND price_type='qfq' AND trade_date<='2025-06-13' ORDER BY trade_date DESC LIMIT 20
) t""")
print("ma20", cur.fetchone())
# adj factor
cur.execute("SELECT adj_factor FROM stock_adj_factor WHERE stock_id='688188' AND trade_date<='2025-06-13' ORDER BY trade_date DESC LIMIT 1")
print("f_d", cur.fetchone())
cur.execute("SELECT adj_factor FROM stock_adj_factor WHERE stock_id='688188' ORDER BY trade_date DESC LIMIT 1")
print("f_latest", cur.fetchone())
c.close()
