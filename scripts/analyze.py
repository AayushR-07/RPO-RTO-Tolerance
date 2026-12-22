"""Compute measured RPO and RTO from results/writes.csv and results/chaos.json."""
import csv
import json
import psycopg2


def analyze():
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
    conn.close()

    ok = [r for r in rows if r[3] == "ok"]
    err = [r for r in rows if r[3] == "error"]
    if not err:
        raise RuntimeError("No failed writes found - no outage was observed.")

    lost = [r for r in ok if r[0] not in in_db]
    ambiguous = [r for r in err if r[0] in in_db]
    rpo = (t_kill - min(r[1] for r in lost)) if lost else 0.0

    first_err = min(r[1] for r in err)
    last_ok = max(r[2] for r in ok if r[2] <= first_err)
    first_ok_after = min(r[2] for r in ok if r[1] >= first_err)

    return {"attempted": len(rows), "ok": len(ok), "errors": len(err),
            "rows_on_leader": len(in_db), "lost": len(lost),
            "ambiguous": len(ambiguous), "rpo_s": rpo,
            "rto_s": first_ok_after - last_ok}


if __name__ == "__main__":
    for k, v in analyze().items():
        print(f"{k:16}: {v:.2f}" if isinstance(v, float) else f"{k:16}: {v}")
