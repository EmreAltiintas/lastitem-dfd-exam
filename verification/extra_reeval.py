"""Ekstra test: tjekker Read Committed WHERE igen på den nye version af rækken?

Case 1: lager starter på 2. A og B kører begge UPDATE ... SET stock = stock - 1 WHERE stock > 0.
B venter på A. Hvis B bruger A's nye værdi (1), får B 1 række og slutlageret er 0.
Havde B brugt den gamle værdi (2), ville slutlageret være 1.
Case 2: lager starter på 1 og betingelsen er stock = 1. A sætter lageret til 0.
B skal så få 0 rækker, fordi den nye række ikke længere passer.
"""
import threading, time, json, sys
import psycopg2

DSN = "host=127.0.0.1 port=5433 user=postgres dbname=shop"


def reset(stock):
    c = psycopg2.connect(DSN); c.autocommit = True
    cur = c.cursor()
    cur.execute("DROP TABLE IF EXISTS product")
    cur.execute("CREATE TABLE product(id int PRIMARY KEY, stock int NOT NULL CHECK (stock >= 0))")
    cur.execute("INSERT INTO product VALUES (1, %s)", (stock,))
    c.close()


def case(stock, pred):
    reset(stock)
    a = psycopg2.connect(DSN); b = psycopg2.connect(DSN)
    ca, cb = a.cursor(), b.cursor()
    ca.execute(f"UPDATE product SET stock = stock - 1 WHERE id=1 AND {pred}")
    box = {}

    def sb():
        cb.execute(f"UPDATE product SET stock = stock - 1 WHERE id=1 AND {pred}")
        box["rows"] = cb.rowcount

    th = threading.Thread(target=sb); th.start()
    time.sleep(1.0)
    blocked = th.is_alive()
    a.commit(); th.join(); b.commit()
    cur = psycopg2.connect(DSN).cursor()
    cur.execute("SELECT stock FROM product WHERE id=1")
    return {"a_rows": ca.rowcount, "b_blocked": blocked, "b_rows": box["rows"], "final_stock": cur.fetchone()[0]}


out = {"stock2_pred_stock_gt_0": case(2, "stock > 0"), "stock1_pred_stock_eq_1": case(1, "stock = 1")}
print(json.dumps(out))
