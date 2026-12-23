"""Live state server for the RPO/RTO Lab. Run: python dashboard/server.py"""
import json, os, re, subprocess, urllib.request, urllib.error
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import psycopg2

ROOT = os.path.dirname(os.path.abspath(__file__))
PORTS = {"pg1": 8008, "pg2": 8009}  # Patroni REST ports on the host


def get(url):
    """Return (http_status, body). Status is None if nothing answers."""
    try:
        with urllib.request.urlopen(url, timeout=0.8) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, b""
    except Exception:
        return None, b""


def can_write():
    try:
        c = psycopg2.connect(host="localhost", port=5000, dbname="postgres",
                             user="postgres", password="postgres", connect_timeout=1)
        cur = c.cursor()
        cur.execute("select pg_is_in_recovery()")
        rec = cur.fetchone()[0]
        c.close()
        return not rec
    except Exception:
        return False


_hb = False


def write_probe():
    """Do a real write through HAProxy and time it."""
    global _hb
    import time as _t
    t = _t.time()
    try:
        c = psycopg2.connect(host="localhost", port=5000, dbname="postgres", user="postgres",
                             password="postgres", connect_timeout=1,
                             options="-c statement_timeout=1500")
        c.autocommit = True
        cur = c.cursor()
        if not _hb:
            cur.execute("create table if not exists heartbeat (id int primary key, ts timestamptz)")
            _hb = True
        cur.execute("insert into heartbeat values (1, now()) on conflict (id) do update set ts = now()")
        c.close()
    except Exception:
        return {"state": "down", "ms": None}
    ms = int((_t.time() - t) * 1000)
    return {"state": "stalled" if ms >= 1000 else "ok", "ms": ms}


def state():
    up = {n: get(f"http://localhost:{p}/health")[0] is not None for n, p in PORTS.items()}
    members = {}
    for n, p in PORTS.items():
        if up[n]:
            code, body = get(f"http://localhost:{p}/cluster")
            if code == 200:
                members = {m["name"]: m for m in json.loads(body)["members"]}
                break
    route = next((n for n, p in PORTS.items() if up[n] and get(f"http://localhost:{p}/primary")[0] == 200), None)
    nodes = {}
    for n in PORTS:
        m = members.get(n, {})
        nodes[n] = {"up": up[n], "role": m.get("role"), "state": m.get("state"), "tl": m.get("timeline")}
    w = write_probe()
    return {"nodes": nodes, "route": route, "writes": w["state"] == "ok", "wstate": w["state"], "wms": w["ms"]}


def etcd(*args):
    return subprocess.run(["docker", "exec", "etcd", "etcdctl", *args],
                          capture_output=True, text=True, timeout=3)


def lease():
    """Remaining time on the Patroni leader lease stored in etcd."""
    try:
        r = etcd("get", "/service/rpo-lab/leader", "--keys-only", "-w", "json")
        kvs = json.loads(r.stdout).get("kvs")
        if not kvs or not kvs[0].get("lease"):
            return {"held": False}
        t = etcd("lease", "timetolive", format(kvs[0]["lease"], "x"))
        m = re.search(r"TTL\((\d+)s\), remaining\((-?\d+)s\)", t.stdout)
        if not m:
            return {"held": False}
        return {"held": True, "ttl": int(m.group(1)), "remaining": max(0, int(m.group(2)))}
    except Exception:
        return {"held": False, "error": True}


def repl():
    """What the standbys are missing, as seen from the leader."""
    try:
        c = psycopg2.connect(host="localhost", port=5000, dbname="postgres",
                             user="postgres", password="postgres", connect_timeout=1)
        cur = c.cursor()
        cur.execute("""select application_name, state, sync_state,
                       pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn)::bigint
                       from pg_stat_replication""")
        rows = cur.fetchall()
        c.close()
        return {"standbys": [{"name": r[0], "state": r[1], "sync": r[2],
                              "lag_bytes": int(r[3] or 0)} for r in rows]}
    except Exception:
        return {"standbys": [], "error": True}


class H(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/api/state":
            body, ctype = json.dumps(state()).encode(), "application/json"
        elif self.path == "/api/repl":
            body, ctype = json.dumps(repl()).encode(), "application/json"
        elif self.path == "/api/lease":
            body, ctype = json.dumps(lease()).encode(), "application/json"
        else:
            body, ctype = open(f"{ROOT}/index.html", "rb").read(), "text/html; charset=utf-8"
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass


if __name__ == "__main__":
    print("Dashboard on http://localhost:8080  (Ctrl+C to stop)")
    ThreadingHTTPServer(("127.0.0.1", 8080), H).serve_forever()
