# RPO/RTO Lab

A PostgreSQL high-availability cluster that I crash on purpose, to **measure** its RPO and RTO instead of just describing them.

A Python writer inserts numbered rows through HAProxy. A chaos script hard-kills the leader mid-traffic. An analysis script then compares what the application was told was saved with what actually exists on the new leader, and works out the real data loss (RPO) and downtime (RTO). A live dashboard shows it happening.

## Results

Same fault every time: the standby is cut off from the network for 5 seconds, then the leader is killed with `docker kill`.

| Setup | Runs | RTO min / median / max | Lost writes (median) | RPO min / median / max |
|---|---|---|---|---|
| Async replication | 5 | 23.9 / 24.5 / 27.4 s | 104 | 5.1 / 5.2 / 7.2 s |
| Sync replication | 6 | 26.6 / 29.1 / 31.1 s | 0 | 0 s |
| Strict sync replication | 5 | 30.7 / 32.7 / 34.7 s | 0 | 0 s |

**What it shows**

- Async replication lost about 100 acknowledged writes, roughly the 5 seconds of data the standby was missing. It also recovered fastest.
- Sync replication lost nothing, but recovery was about 4.6 s slower at the median, because writes stall while the standby is unreachable.
- Strict sync was the slowest to recover, by a small margin (the ranges of sync and strict overlap, so I would not quote the gap precisely).
- Tighter RPO costs recovery time. This is the consistency vs availability trade-off from distributed systems.

## Architecture

```mermaid
flowchart LR
  APP[Writer app] --> HAP[HAProxy :5000]
  HAP -->|"GET /primary = 200"| PG1[pg1 + Patroni]
  HAP -.->|"503 on replicas"| PG2[pg2 + Patroni]
  PG1 -->|streaming replication| PG2
  PG1 <--> ETCD[(etcd: leader lease)]
  PG2 <--> ETCD
```

- **Patroni** runs each PostgreSQL node and elects the leader through etcd.
- **etcd** holds a leader lease. If the leader dies, the standby must wait for the lease to expire before taking over, which is why `ttl` drives the RTO.
- **HAProxy** health-checks each node's Patroni REST API and sends traffic only to the leader.

## How RPO and RTO are measured

- **Writer** (`scripts/writer.py`): inserts `seq = 1, 2, 3, ...` at about 20 writes per second and logs each attempt as `ok` (acknowledged by the database) or `error`.
- **Chaos** (`scripts/chaos.py`): finds the leader through Patroni and hard-kills it, recording the exact kill time.
- **Analysis** (`scripts/analyze.py`):
  - **RTO** = time from the last successful write before the outage to the first successful write after it.
  - **Lost writes** = rows the writer logged as `ok` that are missing from the new leader. **RPO** = the time span of that lost data, ending at the kill.
- To make the standby fall behind on purpose, the runner disconnects its Docker network for a few seconds (`--lag N`). On a single laptop the replica is otherwise milliseconds behind, so there would be nothing to lose.

## Dashboard

```
python dashboard/server.py     # then open http://localhost:8080
```

- Animated architecture diagram with live node roles and traffic routing
- Leader lease countdown from etcd, which shows why failover takes about 20 s
- Replication lag meter, and a note of how much data was at risk when the leader died
- Write probe that shows OK, **stalled** (waiting for the standby) or **outage**
- Event feed that narrates the failover
- Results table and replay of any recorded run

![Live cluster](docs/live.png)
![Failover in progress](docs/outage.png)
![Results](docs/results.png)
![Replay of an async run](docs/replay-async.png)

## Run it yourself

Requirements: Docker with Compose v2, Python 3.9+, and Linux or WSL2.

```
git clone https://github.com/AayushR-07/RPO-RTO-Tolerance.git
cd RPO-RTO-Tolerance
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

docker compose up -d --build
docker exec pg1 patronictl -c /config/patroni.yml list        # wait for 1 Leader + 1 Replica

# the table the writer uses
docker exec -e PGPASSWORD=postgres pg1 psql -h haproxy -p 5000 -U postgres \
  -c "CREATE TABLE IF NOT EXISTS events (seq bigint PRIMARY KEY, created_at timestamptz DEFAULT now());"

# tuned failure-detection timeouts (the config files default to ttl=30)
docker exec pg1 patronictl -c /config/patroni.yml edit-config --force -s ttl=20 -s loop_wait=5 -s retry_timeout=5
```

Run one experiment (about 2 minutes):

```
python scripts/run_experiment.py --label async-tuned-lag5 --lag 5
python scripts/summarize.py        # Markdown table of all runs
```

Other setups:

```
# sync replication
docker exec pg1 patronictl -c /config/patroni.yml edit-config --force -s synchronous_mode=true
STMT_TIMEOUT_MS=0 python scripts/run_experiment.py --label sync-tuned-lag5 --lag 5

# strict sync (writes block when there is no sync standby)
docker exec pg1 patronictl -c /config/patroni.yml edit-config --force -s synchronous_mode_strict=true
STMT_TIMEOUT_MS=0 python scripts/run_experiment.py --label strict-tuned-lag5 --lag 5 --strict
```

`STMT_TIMEOUT_MS=0` disables the writer's 2 s statement timeout. Without it, a write blocked on the standby would be cancelled and counted as acknowledged when it was not.

Clean up everything, including data and images:

```
docker compose down -v
docker system prune -a
```

## Limitations

- **One laptop.** Real networks have latency, packet loss and partitions. The replication lag here is injected, not natural.
- **Two database nodes and one etcd node.** Production clusters use three of each. Strict sync mode in particular needs a third node to avoid blocking writes during failover. Here the runner restarts the old leader so it can rejoin as the standby.
- **Plain sync mode is not an unconditional zero-loss guarantee.** Patroni drops an unreachable standby from synchronous replication after a short time. The crash in these tests happened before that. Strict mode removes the gap at the cost of availability.
- **Small samples** (5 or 6 runs per setup). Treat the medians as indicative. Default `ttl=30` timeouts gave 27 s and 34 s in two exploratory runs, which are not in the table.
- **Dashboard times are approximate** (about 1 s resolution). The official numbers come from `analyze.py`.
- Passwords in the config files are for local use only.

## Layout

```
config/       Patroni and HAProxy configuration
scripts/      writer, chaos, analyze, run_experiment, summarize
dashboard/    live dashboard (server.py + index.html)
docs/         screenshots
results/      run data (git-ignored)
```
