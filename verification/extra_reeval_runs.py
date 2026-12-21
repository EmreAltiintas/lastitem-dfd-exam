"""Kører testen fra extra_reeval.py 10 gange og gemmer én JSON-fil pr. kørsel i results\.

Begge sessioner kører eksplicit Read Committed. Isolationsniveauet hentes fra serveren
med SHOW transaction_isolation. Tabellen nulstilles før hvert tilfælde.

Brug: extra_reeval_runs.py [antal kørsler, standard 10]
"""
import threading, time, json, sys, datetime
import psycopg2
from psycopg2.extensions import ISOLATION_LEVEL_READ_COMMITTED

DSN = "host=127.0.0.1 port=5433 user=postgres dbname=shop"
RUNS = int(sys.argv[1]) if len(sys.argv) > 1 else 10


def reset(stock):
    c = psycopg2.connect(DSN)
    c.autocommit = True
    cur = c.cursor()
    cur.execute("DROP TABLE IF EXISTS product")
    cur.execute("CREATE TABLE product(id int PRIMARY KEY, stock int NOT NULL CHECK (stock >= 0))")
    cur.execute("INSERT INTO product VALUES (1, %s)", (stock,))
    c.close()


def session():
    c = psycopg2.connect(DSN)
    c.set_session(isolation_level=ISOLATION_LEVEL_READ_COMMITTED)
    return c


def case(stock, cond):
    reset(stock)
    a, b = session(), session()
    ca, cb = a.cursor(), b.cursor()
    ca.execute("SHOW transaction_isolation")
    iso_a = ca.fetchone()[0]
    cb.execute("SHOW transaction_isolation")
    iso_b = cb.fetchone()[0]
    sql = f"UPDATE product SET stock = stock - 1 WHERE id=1 AND {cond}"
    ca.execute(sql)
    box = {}

    def run_b():
        t = time.time()
        cb.execute(sql)
        box["rows"] = cb.rowcount
        box["secs"] = round(time.time() - t, 2)

    th = threading.Thread(target=run_b)
    th.start()
    time.sleep(1.0)
    blocked = th.is_alive()
    a_rows = ca.rowcount
    a.commit()
    th.join()
    b.commit()
    chk = psycopg2.connect(DSN)
    cur = chk.cursor()
    cur.execute("SELECT stock FROM product WHERE id=1")
    final = cur.fetchone()[0]
    chk.close()
    a.close()
    b.close()
    return {"start_stock": stock, "condition": cond, "isolation_a": iso_a, "isolation_b": iso_b,
            "a_rows": a_rows, "b_blocked": blocked, "b_rows": box["rows"],
            "b_wait_secs": box["secs"], "final_stock": final}


chk = psycopg2.connect(DSN)
cur = chk.cursor()
cur.execute("SELECT version()")
version = cur.fetchone()[0]
chk.close()

for n in range(1, RUNS + 1):
    out = {"run": n, "postgres_version": version, "isolation_level": "read committed",
           "timestamp": datetime.datetime.now().isoformat(timespec="seconds"),
           "case1": case(2, "stock > 0"),
           "case2": case(1, "stock = 1")}
    json.dump(out, open(f"results/extra_reeval_run{n}.json", "w"), indent=1)
    print(n, "ok")
