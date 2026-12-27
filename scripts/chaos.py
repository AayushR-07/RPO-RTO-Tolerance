"""Chaos: find the current Patroni leader and hard-kill its container."""
import json
import subprocess
import time
import urllib.error
import urllib.request

NODES = {"pg1": 8008, "pg2": 8009, "pg3": 8010}  # container -> Patroni REST port on the host


def status(port):
    try:
        return urllib.request.urlopen(f"http://localhost:{port}/primary", timeout=5).status
    except urllib.error.HTTPError as e:
        return e.code
    except Exception as e:
        return type(e).__name__


leader, seen = None, {}
for _ in range(15):
    seen = {n: status(p) for n, p in NODES.items()}
    leader = next((n for n, s in seen.items() if s == 200), None)
    if leader:
        break
    time.sleep(1)
if leader is None:
    raise SystemExit(f"No leader found. /primary answers: {seen}")

print(f"Current leader: {leader}")
t_kill = time.time()
subprocess.run(["docker", "kill", leader], check=True, stdout=subprocess.DEVNULL)
t_killed = time.time()

with open("results/chaos.json", "w") as f:
    json.dump({"killed": leader, "t_kill": t_kill, "t_killed": t_killed}, f)
print(f"Killed {leader} at {t_kill:.3f}")
