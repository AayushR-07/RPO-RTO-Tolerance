"""Continuous writer: inserts seq=1,2,3... through HAProxy and logs every attempt."""
import os
import time
import psycopg2

DSN = dict(host="localhost", port=5000, dbname="postgres",
           user="postgres", password="postgres", connect_timeout=2)
RATE = 20  # target writes per second


def connect():
    conn = psycopg2.connect(**DSN, options=f"-c statement_timeout={os.environ.get('STMT_TIMEOUT_MS', '2000')}")
    conn.autocommit = True  # each INSERT commits on its own
    return conn


conn, seq, last_status = None, 0, "ok"
c0 = connect()
c0.cursor().execute("TRUNCATE events")
c0.close()
with open("results/writes.csv", "w", buffering=1) as log:
    log.write("seq,t_start,t_end,status\n")
    print("Writing... press Ctrl+C to stop")
    try:
        while True:
            seq += 1
            t_start = time.time()
            status = "ok"
            try:
                if conn is None or conn.closed:
                    conn = connect()
                with conn.cursor() as cur:
                    cur.execute("INSERT INTO events (seq) VALUES (%s)", (seq,))
            except Exception:
                status = "error"
                try:
                    conn.close()
                except Exception:
                    pass
                conn = None
            t_end = time.time()
            log.write(f"{seq},{t_start:.6f},{t_end:.6f},{status}\n")
            if status != last_status:
                print(f"[seq {seq}] writes {'FAILING' if status == 'error' else 'RECOVERED'}")
                last_status = status
            time.sleep(max(0, 1 / RATE - (t_end - t_start)))
    except KeyboardInterrupt:
        print(f"\nStopped after {seq} attempts")
