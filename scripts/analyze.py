"""Compute measured RPO and RTO from results/writes.csv and results/chaos.json."""
import csv
import json
import psycopg2

rows = []
with open("results/writes.csv") as f:
    for r in csv.DictReader(f):
        rows.append((int(r["seq"]), float(r["t_start"]), float(r["t_end"]), r["status"]))
t_kill = json.load(open("results/chaos.json"))["t_kill"]

conn = psycopg2.connect(host="localhost", port=5000, dbname="postgres",
                        user="postgres", password="postgres", connect_timeout=5)
cur = conn.cursor()
cur.execute("SELECT seq FROM events")
in_db = {r[0] for r in cur.fetchall()}

ok = [r for r in rows if r[3] == "ok"]
err = [r for r in rows if r[3] == "error"]

# RPO: writes the database acknowledged but the new leader does not have
lost = [r for r in ok if r[0] not in in_db]
# Ambiguous: reported as failed, but actually committed
ambiguous = [r for r in err if r[0] in in_db]
rpo = (t_kill - min(r[1] for r in lost)) if lost else 0.0

if not err:
    raise SystemExit("No failed writes found - no outage was observed.")

# RTO: last successful write before the outage -> first successful write after it
first_err = min(r[1] for r in err)
last_ok = max(r[2] for r in ok if r[2] <= first_err)
first_ok_after = min(r[2] for r in ok if r[1] >= first_err)
rto = first_ok_after - last_ok

print("=== Measured results ===")
print(f"Writes attempted            : {len(rows)}")
print(f"Acknowledged (ok)           : {len(ok)}")
print(f"Failed (error)              : {len(err)}")
print(f"Rows on new leader          : {len(in_db)}")
print(f"Acknowledged writes LOST    : {len(lost)}")
print(f"Ambiguous (failed but kept) : {len(ambiguous)}")
print(f"RPO (data-loss window)      : {rpo:.2f} s")
print(f"RTO (downtime)              : {rto:.2f} s")
