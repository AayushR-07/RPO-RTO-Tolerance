"""Run one full failover experiment (3-node cluster) and append the result to results/runs.csv."""
import argparse
import csv
import json
import os
import shutil
import signal
import subprocess
import sys
import time
import urllib.request
from datetime import datetime

import psycopg2
from analyze import analyze

NODES = {"pg1": 8008, "pg2": 8009, "pg3": 8010}  # container -> Patroni REST port on the host
DEVNULL = subprocess.DEVNULL

import atexit

writer, cut = None, {}


def cleanup():
    """Always leave the cluster usable, even if the run fails."""
    if writer is not None and writer.poll() is None:
        writer.kill()
    for name, net in cut.items():
        subprocess.run(["docker", "network", "connect", "--alias", name, net, name],
                       stdout=DEVNULL, stderr=DEVNULL)


atexit.register(cleanup)

parser = argparse.ArgumentParser()
parser.add_argument("--label", default="baseline", help="name of this configuration")
parser.add_argument("--lag", type=int, default=0,
                    help="cut every standby off the network this many seconds before the crash")
parser.add_argument("--strict", action="store_true",
                    help="after failover, restart the old leader and wait for a sync standby "
                         "(only needed with 2 nodes)")
args = parser.parse_args()


def members():
    for port in NODES.values():
        try:
            with urllib.request.urlopen(f"http://localhost:{port}/cluster", timeout=2) as r:
                return json.load(r)["members"]
        except Exception:
            continue
    return []


def healthy():
    m = members()
    leaders = [x for x in m if x["role"] == "leader" and x["state"] == "running"]
    others = [x for x in m if x["role"] != "leader" and x["state"] == "streaming"]
    return len(m) == len(NODES) and len(leaders) == 1 and len(others) == len(NODES) - 1


def can_write():
    try:
        conn = psycopg2.connect(host="localhost", port=5000, dbname="postgres",
                                user="postgres", password="postgres", connect_timeout=2)
        cur = conn.cursor()
        cur.execute("SELECT pg_is_in_recovery()")
        in_recovery = cur.fetchone()[0]
        conn.close()
        return not in_recovery
    except Exception:
        return False


def has_sync_standby():
    try:
        conn = psycopg2.connect(host="localhost", port=5000, dbname="postgres",
                                user="postgres", password="postgres", connect_timeout=2)
        cur = conn.cursor()
        cur.execute("SELECT count(*) FROM pg_stat_replication WHERE sync_state = 'sync'")
        n = cur.fetchone()[0]
        conn.close()
        return n > 0
    except Exception:
        return False


def wait_for(check, what, timeout):
    start = time.time()
    while not check():
        if time.time() - start > timeout:
            sys.exit(f"Timed out waiting for: {what}")
        time.sleep(1)
    return time.time() - start


def network_of(container):
    fmt = "{{range $k,$v := .NetworkSettings.Networks}}{{$k}}{{end}}"
    return subprocess.check_output(["docker", "inspect", container, "--format", fmt], text=True).strip()


os.makedirs("results", exist_ok=True)
subprocess.run(["docker", "start", *NODES], stdout=DEVNULL, stderr=DEVNULL)

print("1/6 Waiting for a healthy cluster...")
wait_for(healthy, "healthy cluster", 180)
wait_for(can_write, "writable primary", 60)

print("2/6 Starting writer, warming up for 10 s...")
writer = subprocess.Popen([sys.executable, "scripts/writer.py"], stdout=DEVNULL)
time.sleep(10)

cut = {}
if args.lag:
    leader_name = next(x["name"] for x in members() if x["role"] == "leader")
    cut = {x["name"]: network_of(x["name"]) for x in members() if x["name"] != leader_name}
    print(f"    Cutting network to {', '.join(cut)} for {args.lag} s (simulated replication lag)...")
    for name, net in cut.items():
        subprocess.run(["docker", "network", "disconnect", net, name], stdout=DEVNULL)
    time.sleep(args.lag)

print("3/6 Killing the leader...")
subprocess.run([sys.executable, "scripts/chaos.py"], check=True)
killed = json.load(open("results/chaos.json"))["killed"]

for name, net in cut.items():
    subprocess.run(["docker", "network", "connect", "--alias", name, net, name], stdout=DEVNULL)

print("4/6 Waiting for the cluster to accept writes again...")
waited = wait_for(can_write, "recovery", 180)
print(f"    writable again after about {waited:.0f} s")
if args.strict:
    print(f"    strict mode: restarting {killed} so a sync standby can attach...")
    subprocess.run(["docker", "start", killed], stdout=DEVNULL)
    wait_for(has_sync_standby, "sync standby", 240)
time.sleep(5)

print("5/6 Stopping writer and analyzing...")
writer.send_signal(signal.SIGINT)
writer.wait(timeout=15)
res = analyze()
for k, v in res.items():
    print(f"    {k:16}: {v:.2f}" if isinstance(v, float) else f"    {k:16}: {v}")

run_dir = f"results/runs/{datetime.now():%Y%m%d-%H%M%S}-{args.label}"
os.makedirs(run_dir, exist_ok=True)
shutil.copy("results/writes.csv", run_dir)
shutil.copy("results/chaos.json", run_dir)

new_file = not os.path.exists("results/runs.csv")
with open("results/runs.csv", "a", newline="") as f:
    w = csv.writer(f)
    if new_file:
        w.writerow(["timestamp", "label", "killed", "rto_s", "rpo_s", "lost", "ambiguous", "errors"])
    w.writerow([datetime.now().isoformat(timespec="seconds"), args.label, killed,
                f"{res['rto_s']:.2f}", f"{res['rpo_s']:.2f}", res["lost"],
                res["ambiguous"], res["errors"]])

print(f"6/6 Restarting {killed} and waiting for the cluster to heal...")
subprocess.run(["docker", "start", killed], stdout=DEVNULL)
wait_for(healthy, "healthy cluster", 180)
print("Done. Result saved to results/runs.csv")
