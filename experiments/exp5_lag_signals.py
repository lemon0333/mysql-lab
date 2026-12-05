"""Experiment 5: which lag signal tells the truth?

Under write load, disturb replication three ways and sample every second:
  - Seconds_Behind_Source         (what the replica reports; what most dashboards and ProxySQL use)
  - heartbeat lag                 (source writes NOW(6) every 0.5 s; age of the replica's copy)
  - not received / not applied    (GTID comparison with the source)
  - RPO exposure                  (source transactions that no replica has = loss if it died now)
  - stale read age via ProxySQL   (how old the data is that the app actually reads)

  apply_blocked : LOCK TABLES on mysql3 for 20 s (the replica receives but cannot apply)
  link_4mbit    : source -> replica link throttled to 4 Mbit (the replicas receive late)
  blackhole_60s : packets from the source to the replicas silently dropped, replicas on the
                  MySQL default replica_net_timeout = 60 s (a half-open connection)
  blackhole_4s  : same, with the lab setting replica_net_timeout = 4 s
  blackhole_60s_hb : as blackhole_60s, but ProxySQL judges lag by the heartbeat table
                  (mysql-monitor_replication_lag_use_percona_heartbeat) instead of Seconds_Behind_Source

The two network scenarios end by killing the source; the controller fails over and we compare
the RPO exposure read just before the kill with the transactions really lost.
"""
import json, os, subprocess, sys, threading, time
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "tools"))
from common import conn, q, one, log, proxysql_admin
import ha_exporter
from exp1_failover import throttle_replica_link, gtid_count, sh, DC, ROOT
import pymysql

OUT = os.path.join(ROOT, "results", "exp5_lag_signals.json")


def cid(n):
    return subprocess.run([*DC, "ps", "-q", n], cwd=ROOT, capture_output=True, text=True).stdout.strip()


def ip(n):
    return subprocess.run(["docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
                           cid(n)], capture_output=True, text=True).stdout.strip()


def in_source_netns(cmd):
    sh("docker", "run", "--rm", "--net", f"container:{cid('mysql1')}", "--cap-add", "NET_ADMIN",
       "nicolaka/netshoot", "sh", "-c", cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def blackhole(on):
    act = "-A" if on else "-D"
    in_source_netns(" && ".join(f"iptables {act} OUTPUT -d {ip(n)} -j DROP" for n in ("mysql2", "mysql3")))


def set_net_timeout(sec):
    for n in ("mysql2", "mysql3"):
        c = conn(n, timeout=2)
        q(c, "STOP REPLICA")
        q(c, f"SET GLOBAL replica_net_timeout = {sec}")
        q(c, f"CHANGE REPLICATION SOURCE TO SOURCE_HEARTBEAT_PERIOD = {sec / 2}")
        q(c, "START REPLICA")


def parse(text):
    m = {}
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        k, v = line.rsplit(" ", 1)
        m[k] = float(v)
    return m


def stale_read_age():
    """A fresh app connection through ProxySQL: how old is the data a SELECT returns?"""
    try:
        c = pymysql.connect(host="127.0.0.1", port=6033, user="app", password="apppw",
                            connect_timeout=1, read_timeout=2, autocommit=True)
        with c.cursor() as cur:
            cur.execute("SELECT TIMESTAMPDIFF(MICROSECOND, ts, NOW(6)) / 1e6 FROM percona.heartbeat WHERE id = 1")
            r = cur.fetchone()
        c.close()
        return float(r[0]) if r else None
    except Exception:
        return None


def sampler(stop, rows, t0):
    cs = ha_exporter.Conns(True)
    while not stop.is_set():
        t = time.time()
        try:
            m = parse(ha_exporter.collect(cs))
        except Exception:
            m = {}
        row = {"t": round(t - t0, 1), "read_age_s": stale_read_age(),
               "rpo_exposure": next((v for k, v in m.items() if k.startswith("lab_rpo_exposure_trx")), None)}
        for n in ("mysql2", "mysql3"):
            g = lambda name: m.get(f'{name}{{instance="{n}"}}')
            row[n] = {"sbs": g("lab_seconds_behind_source"), "hb": g("lab_heartbeat_lag_seconds"),
                      "not_received": g("lab_replica_not_received_trx"),
                      "not_applied": g("lab_replica_not_applied_trx"), "io": g("lab_replica_io_running")}
        rows.append(row)
        time.sleep(max(0, 1 - (time.time() - t)))


def proxysql_heartbeat(table):
    a = proxysql_admin()
    q(a, f"SET mysql-monitor_replication_lag_use_percona_heartbeat = '{table}'")
    q(a, "LOAD MYSQL VARIABLES TO RUNTIME")
    a.close()


def scenario(name, disturb_s=20, kill=False):
    sh("experiments/lab_reset.sh", stdout=subprocess.DEVNULL)
    proxysql_heartbeat("percona.heartbeat" if name.endswith("_hb") else "")
    if name.startswith("blackhole_60s"):
        set_net_timeout(60)
    time.sleep(2)
    wo = f"/tmp/w5_{name}.json"
    wr = subprocess.Popen([sys.executable, "tools/writer.py", "--threads", "8", "--seconds", "60",
                           "--out", wo, "--metrics-port", "9201"], cwd=ROOT, stdout=subprocess.DEVNULL)
    stop, rows, t0 = threading.Event(), [], time.time()
    th = threading.Thread(target=sampler, args=(stop, rows, t0), daemon=True); th.start()
    time.sleep(5)
    t_on = time.time() - t0
    lock = None
    if name == "apply_blocked":
        lock = conn("mysql3", timeout=2); q(lock, "LOCK TABLES lab.orders READ")
    elif name == "link_4mbit":
        throttle_replica_link(4)
    else:
        blackhole(True)
    time.sleep(disturb_s)
    res = {"scenario": name, "disturb_from_s": round(t_on, 1), "disturb_s": disturb_s}
    if kill:
        exp = rows[-1]["rpo_exposure"]
        ev = f"/tmp/ev5_{name}.json"
        if os.path.exists(ev):
            os.remove(ev)
        fo = subprocess.Popen([sys.executable, "tools/failover.py", "--once", "--events", ev,
                               "--metrics-port", "9202"], cwd=ROOT, stdout=open(f"/tmp/fo5_{name}.log", "w"),
                              stderr=subprocess.STDOUT)
        time.sleep(1.5)
        exp = rows[-1]["rpo_exposure"]
        res["rpo_exposure_at_kill"] = exp
        res["kill_at_s"] = round(time.time() - t0, 1)
        sh(*DC, "kill", "mysql1", stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        fo.wait(timeout=180)
        e = json.load(open(ev))
        new = e["new"]
        c = conn(new, timeout=3)
        new_exec = one(c, "SELECT @@global.gtid_executed AS g")["g"]
        time.sleep(1)
        sh(*DC, "start", "mysql1", stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(60):
            try:
                oc = conn("mysql1", timeout=2); one(oc, "SELECT 1"); break
            except Exception:
                time.sleep(1)
        lost = one(c, "SELECT GTID_SUBTRACT(%s, %s) AS g", one(oc, "SELECT @@global.gtid_executed AS g")["g"], new_exec)["g"]
        res["lost_trx_actual"] = gtid_count(lost)
        ts = dict(e["events"])
        res["detect_s"] = round(ts["confirmed"] - (res["kill_at_s"] + t0), 2)
        res["new_source"] = new
    else:
        if lock:
            q(lock, "UNLOCK TABLES"); lock.close()
        elif name == "link_4mbit":
            pass
        else:
            blackhole(False)
    time.sleep(10)
    stop.set(); th.join(); wr.wait()
    w = json.load(open(wo))
    if kill:
        present = {r["id"] for r in q(conn(res["new_source"], timeout=3), "SELECT id FROM lab.orders")}
        res["lost_acked_writes"] = sum(1 for x in w["acked_ids"] if x not in present)
    res["samples"] = rows
    log(name, {k: v for k, v in res.items() if k != "samples"})
    return res


def main():
    which = sys.argv[1:] or ["apply_blocked", "link_4mbit", "blackhole_60s", "blackhole_4s", "blackhole_60s_hb"]
    out = json.load(open(OUT)) if os.path.exists(OUT) else []
    out = [r for r in out if r["scenario"] not in which]
    for name in which:
        out.append(scenario(name, kill=name != "apply_blocked"))
        json.dump(out, open(OUT, "w"), indent=1)


if __name__ == "__main__":
    main()
