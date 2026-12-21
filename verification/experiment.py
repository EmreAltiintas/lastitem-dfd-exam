"""Experiment for DBD synopsis: the last item in the shop.
Part 1: two sessions against one PostgreSQL server (primary on port 5433).
Part 2 is in distributed.py (primary + standby).
"""
import threading, time, json, sys
import psycopg2
from psycopg2 import errors

DSN = "host=127.0.0.1 port=5433 user=postgres dbname=shop"
OUT = {}


def conn(iso=None):
    c = psycopg2.connect(DSN)
    c.autocommit = False
    if iso:
        c.set_session(isolation_level=iso)
    return c


def reset(check):
    c = psycopg2.connect(DSN)
    c.autocommit = True
    cur = c.cursor()
    cur.execute("DROP TABLE IF EXISTS orders; DROP TABLE IF EXISTS product;")
    cur.execute(
        "CREATE TABLE product(id int PRIMARY KEY, name text, stock int NOT NULL"
        + (" CHECK (stock >= 0)" if check else "")
        + ")"
    )
    cur.execute("CREATE TABLE orders(id serial PRIMARY KEY, product_id int REFERENCES product(id), customer text)")
    cur.execute("INSERT INTO product VALUES (1,'Console',1)")
    c.close()


def final():
    c = psycopg2.connect(DSN)
    cur = c.cursor()
    cur.execute("SELECT stock FROM product WHERE id=1")
    stock = cur.fetchone()[0]
    cur.execute("SELECT count(*) FROM orders")
    n = cur.fetchone()[0]
    c.close()
    return {"stock": stock, "orders": n}


def err(e):
    return {"sqlstate": e.pgcode, "msg": e.pgerror.strip().split("\n")[0]}


def run_in_thread(fn):
    box = {}

    def w():
        t = time.time()
        try:
            box["res"] = fn()
        except Exception as e:  # noqa
            box["exc"] = e
        box["secs"] = round(time.time() - t, 2)

    th = threading.Thread(target=w)
    th.start()
    return th, box


def buy(cur, cust):
    cur.execute("INSERT INTO orders(product_id, customer) VALUES (1, %s)", (cust,))


# ---------- 0: naive read-then-write ----------
def naive(check, iso=None):
    reset(check)
    a, b = conn(iso), conn(iso)
    ca, cb = a.cursor(), b.cursor()
    log = {}
    ca.execute("SELECT stock FROM product WHERE id=1"); sa = ca.fetchone()[0]
    cb.execute("SELECT stock FROM product WHERE id=1"); sb = cb.fetchone()[0]
    log["read_a"], log["read_b"] = sa, sb
    ca.execute("UPDATE product SET stock = stock - 1 WHERE id=1"); buy(ca, "A"); a.commit()
    try:
        cb.execute("UPDATE product SET stock = stock - 1 WHERE id=1"); buy(cb, "B"); b.commit()
        log["b"] = "committed"
    except psycopg2.Error as e:
        b.rollback(); log["b"] = err(e)
    log["final"] = final()
    return log


# ---------- A: conditional update ----------
def conditional(iso=None):
    reset(True)
    a, b = conn(iso), conn(iso)
    ca, cb = a.cursor(), b.cursor()
    log = {}
    ca.execute("UPDATE product SET stock = stock - 1 WHERE id=1 AND stock > 0")
    log["a_rows"] = ca.rowcount

    def sb():
        cb.execute("UPDATE product SET stock = stock - 1 WHERE id=1 AND stock > 0")
        return cb.rowcount

    th, box = run_in_thread(sb)
    time.sleep(1.0)
    log["b_blocked_while_a_open"] = th.is_alive()
    buy(ca, "A"); a.commit()
    th.join()
    if "exc" in box:
        b.rollback(); log["b"] = err(box["exc"])
    else:
        log["b_rows"] = box["res"]
        if box["res"] == 1:
            buy(cb, "B")
        b.commit()
    log["b_wait_secs"] = box["secs"]
    log["final"] = final()
    return log


# ---------- B: SELECT ... FOR UPDATE ----------
def for_update(iso=None):
    reset(True)
    a, b = conn(iso), conn(iso)
    ca, cb = a.cursor(), b.cursor()
    log = {}
    ca.execute("SELECT stock FROM product WHERE id=1 FOR UPDATE"); log["a_sees"] = ca.fetchone()[0]

    def sb():
        cb.execute("SELECT stock FROM product WHERE id=1 FOR UPDATE")
        return cb.fetchone()[0]

    th, box = run_in_thread(sb)
    time.sleep(1.0)
    log["b_blocked_while_a_open"] = th.is_alive()
    ca.execute("UPDATE product SET stock = stock - 1 WHERE id=1"); buy(ca, "A"); a.commit()
    th.join()
    if "exc" in box:
        b.rollback(); log["b"] = err(box["exc"])
    else:
        log["b_sees_after_wait"] = box["res"]
        if box["res"] > 0:
            cb.execute("UPDATE product SET stock = stock - 1 WHERE id=1"); buy(cb, "B")
        b.commit()
    log["b_wait_secs"] = box["secs"]
    log["final"] = final()
    return log


# ---------- C: SERIALIZABLE / REPEATABLE READ with read-then-write + retry ----------
def isolated(iso):
    reset(True)
    a, b = conn(iso), conn(iso)
    ca, cb = a.cursor(), b.cursor()
    log = {}
    ca.execute("SELECT stock FROM product WHERE id=1"); log["a_read"] = ca.fetchone()[0]
    cb.execute("SELECT stock FROM product WHERE id=1"); log["b_read"] = cb.fetchone()[0]
    ca.execute("UPDATE product SET stock = stock - 1 WHERE id=1"); buy(ca, "A"); a.commit()
    try:
        cb.execute("UPDATE product SET stock = stock - 1 WHERE id=1"); buy(cb, "B"); b.commit()
        log["b_first_try"] = "committed"
    except psycopg2.Error as e:
        b.rollback(); log["b_first_try"] = err(e)
        # retry the whole transaction
        cb.execute("SELECT stock FROM product WHERE id=1"); s = cb.fetchone()[0]
        log["b_retry_read"] = s
        if s > 0:
            cb.execute("UPDATE product SET stock = stock - 1 WHERE id=1"); buy(cb, "B")
        b.commit()
    log["final"] = final()
    return log


# ---------- C2: serializable, both write order interleaved so SSI (not first-updater-wins) fires ----------
def ssi_pure():
    """Both transactions read stock and COUNT(orders); each inserts an order row and updates stock only if >0.
    Shows the read/write dependency detection."""
    reset(True)
    iso = psycopg2.extensions.ISOLATION_LEVEL_SERIALIZABLE
    a, b = conn(iso), conn(iso)
    ca, cb = a.cursor(), b.cursor()
    log = {}
    for cur in (ca, cb):
        cur.execute("SELECT stock FROM product WHERE id=1"); cur.fetchone()
        cur.execute("SELECT count(*) FROM orders"); cur.fetchone()
    # both only INSERT an order (no UPDATE of the shared row): classic write skew on 'count < stock'
    buy(ca, "A"); buy(cb, "B")
    a.commit()
    try:
        b.commit(); log["b"] = "committed"
    except psycopg2.Error as e:
        b.rollback(); log["b"] = err(e)
    log["final"] = final()
    return log


if __name__ == "__main__":
    RC = psycopg2.extensions.ISOLATION_LEVEL_READ_COMMITTED
    RR = psycopg2.extensions.ISOLATION_LEVEL_REPEATABLE_READ
    SR = psycopg2.extensions.ISOLATION_LEVEL_SERIALIZABLE
    OUT["0_naive_no_check_RC"] = naive(False, RC)
    OUT["0_naive_with_check_RC"] = naive(True, RC)
    OUT["A_conditional_RC"] = conditional(RC)
    OUT["B_for_update_RC"] = for_update(RC)
    OUT["C_repeatable_read"] = isolated(RR)
    OUT["C_serializable"] = isolated(SR)
    OUT["C2_ssi_write_skew"] = ssi_pure()
    print(json.dumps(OUT, indent=1))
    json.dump(OUT, open(sys.argv[1] if len(sys.argv) > 1 else "part1.json", "w"), indent=1)
