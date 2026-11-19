import pymysql
c = pymysql.connect(host="127.0.0.1", user="root", password="51804991", database="nb_stock", charset="utf8mb4", autocommit=True)
cur = c.cursor()
cur.execute("SELECT trx_mysql_thread_id, trx_started, trx_state, trx_query FROM information_schema.innodb_trx")
rows = cur.fetchall()
print("trx:", rows)
for r in rows:
    tid = r[0]
    print("KILL", tid)
    try:
        cur.execute(f"KILL {tid}")
    except Exception as e:
        print("kill fail", e)
cur.execute("SHOW FULL PROCESSLIST")
for r in cur.fetchall():
    cmd = (r[4] or "")
    info = str(r[7] or "")
    if cmd in ("Sleep", "Query", "Execute") and (r[5] or 0) > 20:
        print("long", r[0], cmd, r[5], info[:100])
        if r[0] != c.thread_id():
            try:
                cur.execute(f"KILL {r[0]}")
                print("killed long", r[0])
            except Exception as e:
                print(e)
acct = "DESK_test1"
for t in ["desk_tunnel_session", "desk_fill", "desk_position", "desk_intent", "desk_equity", "desk_account"]:
    cur.execute(f"DELETE FROM {t} WHERE account_number=%s", (acct,))
    print(t, cur.rowcount)
c.close()
print("DONE")
