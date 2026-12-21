"""Opretter to postgres:17-containere i Docker (primær og standby).

Netværk:
  dbd-v-p     primærens netværk mod os (port 5433)
  dbd-v-s     standbys netværk mod os (port 5434)
  dbd-v-repl  fælles netværk til replikering. Når vi kobler containerne fra det,
              får vi et rigtigt netværksbrud mellem primær og standby.
Vi rører kun containere og netværk, der hedder dbd-v-*.
"""
import subprocess, time

IMAGE = "postgres:17"
PRIMARY, STANDBY = "dbd-v-primary", "dbd-v-standby"
NET_P, NET_S, NET_R = "dbd-v-p", "dbd-v-s", "dbd-v-repl"
REPL_ALIAS = "primary-repl"

START_STANDBY = r"""
set -e
mkdir -p "$PGDATA"; chown postgres:postgres "$PGDATA"; chmod 700 "$PGDATA"
if [ ! -s "$PGDATA/PG_VERSION" ]; then
  until gosu postgres pg_basebackup -h primary-repl -U postgres -D "$PGDATA" -R -X stream; do sleep 1; done
fi
exec gosu postgres postgres
"""


def sh(*args, check=True):
    r = subprocess.run(list(args), capture_output=True, text=True)
    if check and r.returncode != 0:
        raise RuntimeError(f"{' '.join(args)}\n{r.stdout}\n{r.stderr}")
    return r


def docker(*args, check=True):
    return sh("docker", *args, check=check)


def psql(container, sql, db="shop"):
    return docker("exec", container, "psql", "-U", "postgres", "-d", db, "-Atc", sql).stdout.strip()


def wait_ready(container, timeout=60):
    t = time.time()
    while time.time() - t < timeout:
        r = docker("exec", container, "pg_isready", "-U", "postgres", "-h", "127.0.0.1", check=False)
        if r.returncode == 0:
            return
        time.sleep(0.5)
    raise RuntimeError("not ready: " + container)


def teardown():
    for c in (PRIMARY, STANDBY):
        docker("rm", "-f", "-v", c, check=False)
    for n in (NET_P, NET_S, NET_R):
        docker("network", "rm", n, check=False)


def setup():
    """Opretter en ny primær og en ny standby. Er færdig, når replikeringen kører."""
    teardown()
    for n in (NET_P, NET_S, NET_R):
        docker("network", "create", n)
    env = ["-e", "POSTGRES_HOST_AUTH_METHOD=trust", "-e", "POSTGRES_DB=shop"]
    docker("create", "--name", PRIMARY, "--network", NET_P, "-p", "127.0.0.1:5433:5432", *env, IMAGE)
    docker("network", "connect", "--alias", REPL_ALIAS, NET_R, PRIMARY)
    docker("start", PRIMARY)
    # postgres-imaget starter serveren om under opsætning, så vi venter, til den er klar
    t = time.time()
    while True:
        r = docker("exec", PRIMARY, "psql", "-U", "postgres", "-h", "127.0.0.1", "-d", "shop", "-Atc", "select 1", check=False)
        if r.returncode == 0 and r.stdout.strip() == "1":
            break
        if time.time() - t > 90:
            raise RuntimeError("primary did not start")
        time.sleep(0.5)
    time.sleep(1)
    docker("exec", PRIMARY, "bash", "-c", "echo 'host replication all all trust' >> \"$PGDATA/pg_hba.conf\"")
    psql(PRIMARY, "select pg_reload_conf()")
    docker("create", "--name", STANDBY, "--network", NET_S, "-p", "127.0.0.1:5434:5432",
           "--entrypoint", "bash", IMAGE, "-c", START_STANDBY)
    docker("network", "connect", NET_R, STANDBY)
    docker("start", STANDBY)
    t = time.time()
    while time.time() - t < 90:
        if psql(PRIMARY, "select count(*) from pg_stat_replication where state='streaming'", db="postgres") == "1":
            break
        time.sleep(0.5)
    else:
        raise RuntimeError("standby not streaming")
    wait_ready(STANDBY)


def partition():
    docker("network", "disconnect", NET_R, PRIMARY)
    docker("network", "disconnect", NET_R, STANDBY)


def heal():
    docker("network", "connect", "--alias", REPL_ALIAS, NET_R, PRIMARY)
    docker("network", "connect", NET_R, STANDBY)


def server_version():
    return psql(PRIMARY, "show server_version", db="postgres")


if __name__ == "__main__":
    import sys
    if sys.argv[1:] == ["down"]:
        teardown()
    else:
        setup()
        print(server_version())
