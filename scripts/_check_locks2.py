import pymysql
c=pymysql.connect(host="127.0.0.1",user="root",password="51804991",database="nb_stock",charset="utf8mb4",autocommit=True)
cur=c.cursor()
cur.execute("SELECT trx_mysql_thread_id, trx_started, trx_state, trx_query FROM information_schema.innodb_trx")
print("trx:", cur.fetchall())
cur.execute("SHOW FULL PROCESSLIST")
for r in cur.fetchall():
    info=str(r[7] or "")
    if "desk_" in info or (r[5] or 0)>10:
        print(r[0], r[4], r[5], info[:160])
c.close()
