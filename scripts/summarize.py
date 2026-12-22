"""Summarize results/runs.csv as a Markdown table (min / median / max per config)."""
import csv
import statistics
from collections import defaultdict

groups = defaultdict(list)
with open("results/runs.csv") as f:
    for r in csv.DictReader(f):
        groups[r["label"]].append(r)


def mmm(values, unit=""):
    return f"{min(values):.1f} / {statistics.median(values):.1f} / {max(values):.1f}{unit}"


print("| Config | Runs | RTO min/median/max | RPO min/median/max | Lost writes (median) |")
print("|---|---|---|---|---|")
for label, rs in groups.items():
    rto = [float(r["rto_s"]) for r in rs]
    rpo = [float(r["rpo_s"]) for r in rs]
    lost = [int(r["lost"]) for r in rs]
    print(f"| {label} | {len(rs)} | {mmm(rto, ' s')} | {mmm(rpo, ' s')} | {statistics.median(lost):.0f} |")
