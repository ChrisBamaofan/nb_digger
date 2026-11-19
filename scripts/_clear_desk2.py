import pymysql
c=pymysql.connect(host="127.0.0.1",user="root",password="51804991",database="nb_stock",charset="utf8mb4",autocommit=True)
cur=c.cursor()
cur.execute("SELECT trx_mysql_thread_id FROM information_schema.innodb_trx")
for (tid,) in cur.fetchall():
    try:
        cur.execute(f"KILL {tid}"); print("kill", tid)
    except Exception as e:
        print(e)
acct="DESK_test1"
for t in ["desk_tunnel_session","desk_fill","desk_position","desk_intent","desk_equity"]:
    cur.execute(f"DELETE FROM {t} WHERE account_number=%s",(acct,)); print(t, cur.rowcount)
# keep account cash reset
cur.execute("UPDATE desk_account SET cash=100000, update_time=NOW() WHERE account_number=%s",(acct,))
print("cash rows", cur.rowcount)
c.close(); print("ok")
