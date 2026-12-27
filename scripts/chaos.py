"""Chaos: find the current Patroni leader and hard-kill its container."""
import json
import subprocess
import time
import urllib.request

NODES = {"pg1": 8008, "pg2": 8009, "pg3": 8010}  # container -> Patroni REST port on the host


def is_leader(port):
    try:
        url = f"http://localhost:{port}/primary"
        return urllib.request.urlopen(url, timeout=2).status == 200
    except Exception:  # 503 (replica) or node down
        return False


leader = next((n for n, p in NODES.items() if is_leader(p)), None)
if leader is None:
    raise SystemExit("No leader found")

print(f"Current leader: {leader}")
t_kill = time.time()
subprocess.run(["docker", "kill", leader], check=True, stdout=subprocess.DEVNULL)
t_killed = time.time()

with open("results/chaos.json", "w") as f:
    json.dump({"killed": leader, "t_kill": t_kill, "t_killed": t_killed}, f)
print(f"Killed {leader} at {t_kill:.3f}")
