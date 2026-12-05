"""Experiment 2: a replica falls behind. Does ProxySQL stop sending reads to it,
and does the alert fire?

A session on mysql3 takes LOCK TABLES lab.orders READ (like a long backup lock or a
heavy report). The replica's SQL thread cannot apply the inserts, so the lag grows.
ProxySQL has max_replication_lag=5 for every reader; Prometheus alerts at > 5 s for 6 s."""
import argparse, json, os, subprocess, sys, threading, time, urllib.request, pymysql
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "tools"))
from common import conn, q, one, log, proxysql_admin

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))


def writer(stop):
    c = pymysql.connect(host="127.0.0.1", port=6033, user="app", password="apppw", autocommit=True)
    i = 0
    while not stop.is_set():
        with c.cursor() as cur:
            cur.execute("INSERT INTO lab.orders(id, writer, payload) VALUES (%s, 99, 'x')", (i,))
        i += 1
        time.sleep(0.002)


def alert_state():
    try:
        d = json.load(urllib.request.urlopen("http://127.0.0.1:9090/api/v1/alerts", timeout=1))
        return sorted({(a["labels"]["alertname"], a["labels"].get("instance", ""), a["state"])
                       for a in d["data"]["alerts"]})
    except Exception:
        return []


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--lock-at", type=float, default=8)
    ap.add_argument("--lock-for", type=float, default=25)
    ap.add_argument("--total", type=float, default=55)
    ap.add_argument("--out", default=os.path.join(ROOT, "results", "exp2_lag_routing.json"))
    a = ap.parse_args()
    subprocess.run(["experiments/lab_reset.sh"], cwd=ROOT, check=True, stdout=subprocess.DEVNULL)
    stop = threading.Event()
    threading.Thread(target=writer, args=(stop,), daemon=True).start()
    adm = proxysql_admin()
    m2, m3 = conn("mysql2"), conn("mysql3")
    locker = conn("mysql3", read_timeout=600)
    rows, t0, locked, unlocked = [], time.time(), False, False
    while time.time() - t0 < a.total:
        t = time.time() - t0
        if not locked and t >= a.lock_at:
            q(locker, "LOCK TABLES lab.orders READ"); locked = True; log("mysql3: LOCK TABLES (apply blocked)")
        if locked and not unlocked and t >= a.lock_at + a.lock_for:
            q(locker, "UNLOCK TABLES"); unlocked = True; log("mysql3: UNLOCK TABLES")
        served = {"mysql2": 0, "mysql3": 0, "mysql1": 0}
        for _ in range(20):  # a fresh client connection each time, like many app servers
            r = pymysql.connect(host="127.0.0.1", port=6033, user="app", password="apppw", autocommit=True)
            with r.cursor() as cur:
                cur.execute("SELECT @@hostname")
                served[cur.fetchone()[0]] += 1
            r.close()
        lag = {n: one(c, "SHOW REPLICA STATUS")["Seconds_Behind_Source"] for n, c in (("mysql2", m2), ("mysql3", m3))}
        st = {r["hostname"]: r["status"] for r in q(adm, "SELECT hostname, status FROM runtime_mysql_servers WHERE hostgroup_id=20")}
        al = [x for x in alert_state() if x[0] == "ReplicationLagHigh"]
        rows.append({"t": round(t, 1), "lag": lag, "reads_of_20": served, "proxysql": st, "alerts": al})
        log(f"t={t:5.1f} lag={lag} reads={served} proxysql={st} alert={al}")
        time.sleep(max(0, 1 - (time.time() - t0 - t)))
    stop.set()
    json.dump(rows, open(a.out, "w"), indent=1)


if __name__ == "__main__":
    main()
