"""To servere: primær på port 5433 og hot standby på port 5434 (streaming replication).
Tilpasset kopi af scripts/distributed.py til Docker (postgres:17). Selve eksperimentet er
det samme. Kun start/stop af servere, promovering og netværksbrud går nu via docker.

Brug: distributed.py UDFIL.json [pg_ctl|pg_promote] [stop|partition]
"""
import time, json, threading, sys
import psycopg2
import infra

P = "host=127.0.0.1 port=5433 user=postgres dbname=shop"
S = "host=127.0.0.1 port=5434 user=postgres dbname=shop"
OUTFILE = sys.argv[1] if len(sys.argv) > 1 else "part2.json"
PROMOTE = sys.argv[2] if len(sys.argv) > 2 else "pg_ctl"
D4MODE = sys.argv[3] if len(sys.argv) > 3 else "stop"
OUT = {"promote_method": PROMOTE, "d4_mode": D4MODE}


VIA_EXEC = False  # True, mens en container er koblet fra netværk: porten virker ikke, så vi kører psql inde i containeren


def q_exec(dsn, sql, fetch=True):
    """Gør det samme som q(), men kører psql inde i serverens egen container."""
    container = infra.PRIMARY if dsn == P else infra.STANDBY
    r = infra.docker("exec", container, "psql", "-U", "postgres", "-d", "shop", "-At", "-c", sql, check=False)
    if r.returncode != 0:
        raise ExecError(r.stderr.strip())
    lines = r.stdout.strip().splitlines()
    tag = lines[-1] if lines else ""
    is_select = sql.lstrip().upper().startswith("SELECT")
    if fetch and (is_select or "RETURNING" in sql.upper()):
        data = lines if is_select else lines[:-1]  # psql skriver ingen kommando-tag for SELECT
        return [tuple(int(x) if x.lstrip("-").isdigit() else {"t": True, "f": False}.get(x, x) for x in ln.split("|"))
                for ln in data]
    return int(tag.split()[-1]) if tag else 0


class ExecError(Exception):
    pass


def q(dsn, sql, fetch=True):
    if VIA_EXEC:
        return q_exec(dsn, sql, fetch)
    c = psycopg2.connect(dsn)
    c.autocommit = True
    cur = c.cursor()
    cur.execute(sql)
    r = cur.fetchall() if fetch and cur.description else cur.rowcount
    c.close()
    return r


def err(e):
    if isinstance(e, ExecError):
        return {"sqlstate": None, "msg": str(e).split("\n")[0]}
    return {"sqlstate": e.pgcode, "msg": e.pgerror.strip().split("\n")[0]}


def wait_stock(dsn, val, timeout=30):
    t = time.time()
    while time.time() - t < timeout:
        if q(dsn, "SELECT stock FROM product WHERE id=1")[0][0] == val:
            return round(time.time() - t, 2)
        time.sleep(0.05)
    return None


infra.setup()
OUT["server_version"] = infra.server_version()

# ny tilstand på primær
q(P, "DROP TABLE IF EXISTS orders; DROP TABLE IF EXISTS product;", False)
q(P, "CREATE TABLE product(id int PRIMARY KEY, name text, stock int NOT NULL CHECK (stock>=0))", False)
q(P, "CREATE TABLE orders(id serial PRIMARY KEY, product_id int, customer text, server text)", False)
q(P, "INSERT INTO product VALUES (1,'Console',1)", False)
wait_stock(S, 1)

# D1: skrivning på standby
try:
    q(S, "UPDATE product SET stock = stock - 1 WHERE id=1 AND stock>0", False)
    OUT["D1_write_on_standby"] = "accepted"
except psycopg2.Error as e:
    OUT["D1_write_on_standby"] = err(e)

# D2: standby er bagud, mens replay er på pause
q(S, "SELECT pg_wal_replay_pause()")
rows = q(P, "UPDATE product SET stock = stock - 1 WHERE id=1 AND stock>0 RETURNING stock")
OUT["D2_primary_after_sale"] = q(P, "SELECT stock FROM product WHERE id=1")[0][0]
OUT["D2_standby_read_during_pause"] = q(S, "SELECT stock FROM product WHERE id=1")[0][0]
q(S, "SELECT pg_wal_replay_resume()")
OUT["D2_secs_until_standby_sees_0"] = wait_stock(S, 0)

# sæt lager til 1 på begge
q(P, "UPDATE product SET stock=1 WHERE id=1", False)
wait_stock(S, 1)

# D4: synkron replikering, mens standby er nede
q(P, "ALTER SYSTEM SET synchronous_standby_names = '*'", False)
q(P, "SELECT pg_reload_conf()")
time.sleep(1)
OUT["D4_sync_state"] = q(P, "SELECT sync_state FROM pg_stat_replication")
if D4MODE == "stop":
    infra.docker("stop", infra.STANDBY)
else:
    infra.partition()
    VIA_EXEC = True
box = {}


def sale():
    t = time.time()
    try:
        box["rows"] = q(P, "UPDATE product SET stock = stock - 1 WHERE id=1 AND stock>0", False)
    except (psycopg2.Error, ExecError) as e:
        box["err"] = err(e)
    box["secs"] = round(time.time() - t, 2)


th = threading.Thread(target=sale)
th.start()
time.sleep(5)
OUT["D4_sale_finished_after_5s_with_standby_down"] = not th.is_alive()
if D4MODE == "stop":
    infra.docker("start", infra.STANDBY)
    infra.wait_ready(infra.STANDBY)
else:
    infra.heal()
th.join()
VIA_EXEC = False
OUT["D4_sale_total_secs_until_standby_back"] = box.get("secs")
OUT["D4_result"] = box.get("rows", box.get("err"))
q(P, "ALTER SYSTEM RESET synchronous_standby_names", False)
q(P, "SELECT pg_reload_conf()")
OUT["D4_secs_until_standby_sees_0"] = wait_stock(S, 0)

# sæt lager til 1 på begge (via replikering)
q(P, "UPDATE product SET stock=1 WHERE id=1", False)
wait_stock(S, 1)

# D3: split brain. Vi laver et rigtigt netværksbrud og promoverer standby,
# mens den gamle primær stadig tager imod skrivninger.
infra.partition()
VIA_EXEC = True
if PROMOTE == "pg_ctl":
    infra.docker("exec", "-u", "postgres", infra.STANDBY, "bash", "-c", 'pg_ctl -D "$PGDATA" -w promote')
else:
    OUT["D3_pg_promote_result"] = q(S, "SELECT pg_promote(true, 60)")[0][0]
time.sleep(1)
OUT["D3_standby_in_recovery_after_promote"] = q(S, "SELECT pg_is_in_recovery()")[0][0]
ra = q(P, "UPDATE product SET stock = stock - 1 WHERE id=1 AND stock>0 RETURNING stock")
rb = q(S, "UPDATE product SET stock = stock - 1 WHERE id=1 AND stock>0 RETURNING stock")
q(P, "INSERT INTO orders(product_id,customer,server) VALUES (1,'A','primary')", False)
q(S, "INSERT INTO orders(product_id,customer,server) VALUES (1,'B','promoted-standby')", False)
OUT["D3_customer_A_on_old_primary_rows"] = len(ra)
OUT["D3_customer_B_on_promoted_standby_rows"] = len(rb)
OUT["D3_stock_primary"] = q(P, "SELECT stock FROM product WHERE id=1")[0][0]
OUT["D3_stock_standby"] = q(S, "SELECT stock FROM product WHERE id=1")[0][0]
OUT["D3_orders_primary"] = q(P, "SELECT count(*) FROM orders")[0][0]
OUT["D3_orders_standby"] = q(S, "SELECT count(*) FROM orders")[0][0]
print(json.dumps(OUT, indent=1, default=str))
json.dump(OUT, open(OUTFILE, "w"), indent=1, default=str)
