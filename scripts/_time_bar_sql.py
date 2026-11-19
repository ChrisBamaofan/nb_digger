import pymysql, time
c=pymysql.connect(host="127.0.0.1",user="root",password="51804991",database="nb_stock",charset="utf8mb4")
cur=c.cursor()
sql_old="SELECT trade_date FROM stock_bar_raw WHERE stock_id IN ('002250','600812','605118','688049') AND scope_type='day' AND trade_date < '2025-06-03' ORDER BY trade_date DESC LIMIT 1"
sql_new="SELECT trade_date FROM stock_bar_raw WHERE stock_id='002250' AND scope_type='day' AND price_type='raw' AND trade_date < '2025-06-03' ORDER BY trade_date DESC LIMIT 1"
t0=time.time(); cur.execute(sql_new); print("new", cur.fetchone(), round((time.time()-t0)*1000),"ms")
c.close()
