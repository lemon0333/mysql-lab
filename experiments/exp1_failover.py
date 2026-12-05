"""Experiment 1: kill the source under write load and measure
   - how long writes were unavailable (longest gap between acknowledged writes)
   - how many acknowledged writes are missing on the new source (lost)
   - how many transactions exist only on the old source (errant GTIDs) when it comes back
for asynchronous vs semi-synchronous replication."""
import argparse, json, os, subprocess, sys, time
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "tools"))
from common import conn, q, one, log

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
DC = os.environ.get("DC", "docker compose").split()


def sh(*cmd, **kw):
    return subprocess.run(list(cmd), cwd=ROOT, check=True, **kw)


def gtid_count(gset):
    n = 0
    for part in gset.replace("\n", "").split(","):
        if not part.strip():
            continue
        for rng in part.split(":")[1:]:
            a, _, b = rng.partition("-")
            n += (int(b) if b else int(a)) - int(a) + 1
    return n


def throttle_replica_link(mbit):
    """Limit bandwidth only on mysql1 -> replicas (a congested cross-zone link).
    Client traffic through ProxySQL is untouched, so under async replication a write
    can be acknowledged long before its binlog event reaches any replica.
    (netem delay would be nicer, but this kernel has no sch_netem; htb is available.)"""
    docker = DC[:-1] if DC[-1] == "compose" else ["docker"]
    def cid(n):
        return subprocess.run([*DC, "ps", "-q", n], cwd=ROOT, capture_output=True, text=True).stdout.strip()
    ips = [subprocess.run([*docker, "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
                           cid(n)], capture_output=True, text=True).stdout.strip() for n in ("mysql2", "mysql3")]
    cmds = ["tc qdisc add dev eth0 root handle 1: htb default 20 r2q 1",
            f"tc class add dev eth0 parent 1: classid 1:10 htb rate {mbit}mbit",
            "tc class add dev eth0 parent 1: classid 1:20 htb rate 10gbit"]
    cmds += [f"tc filter add dev eth0 protocol ip parent 1:0 prio 1 u32 match ip dst {ip}/32 flowid 1:10" for ip in ips]
    sh(*docker, "run", "--rm", "--net", f"container:{cid('mysql1')}", "--cap-add", "NET_ADMIN",
       "nicolaka/netshoot", "sh", "-c", " && ".join(cmds), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def trial(mode, i, kill_after, seconds, threads, link_mbit=0):
    sh("experiments/lab_reset.sh", *(["--semisync"] if mode == "semisync" else []),
       stdout=subprocess.DEVNULL)
    if link_mbit:
        throttle_replica_link(link_mbit)
    ev, wo = f"/tmp/ev_{mode}_{i}.json", f"/tmp/w_{mode}_{i}.json"
    for f in (ev, wo):
        if os.path.exists(f):
            os.remove(f)
    fo = subprocess.Popen([sys.executable, "tools/failover.py", "--once", "--events", ev],
                          cwd=ROOT, stdout=open(f"/tmp/fo_{mode}_{i}.log", "w"), stderr=subprocess.STDOUT)
    time.sleep(1)
    wr = subprocess.Popen([sys.executable, "tools/writer.py", "--threads", str(threads),
                           "--seconds", str(seconds), "--out", wo], cwd=ROOT, stdout=subprocess.PIPE)
    time.sleep(kill_after)
    lag = {}
    for n in ("mysql2", "mysql3"):  # how far behind were the replicas right before the crash?
        r = one(conn(n, timeout=1), "SHOW REPLICA STATUS")
        lag[n] = r["Seconds_Behind_Source"]
    t_kill = time.time()
    sh(*DC, "kill", "mysql1", stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    wr.wait(); fo.wait(timeout=120)
    time.sleep(2)  # let the repointed replicas catch up
    e = json.load(open(ev)); w = json.load(open(wo))
    new = e["new"]
    c = conn(new, timeout=3)
    present = {r["id"] for r in q(c, "SELECT id FROM lab.orders")}
    acked = w["acked_ids"]
    lost = [x for x in acked if x not in present]
    new_exec = one(c, "SELECT @@global.gtid_executed AS g")["g"]
    # bring the old source back: it must come up read-only, with its extra transactions
    sh(*DC, "start", "mysql1", stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(60):
        try:
            oc = conn("mysql1", timeout=2); one(oc, "SELECT 1"); break
        except Exception:
            time.sleep(1)
    old_ro = one(oc, "SELECT @@global.super_read_only AS r")["r"]
    errant = one(c, "SELECT GTID_SUBTRACT(%s, %s) AS g",
                 one(oc, "SELECT @@global.gtid_executed AS g")["g"], new_exec)["g"]
    ts = dict(e["events"])
    row = {
        "mode": mode, "trial": i, "replica_link_mbit": link_mbit or None, "lag_at_kill_s": max(v or 0 for v in lag.values()),
        "writes_per_s_before_kill": round(sum(1 for x in w["acked_times"] if x < t_kill) / kill_after, 0), "new_source": new,
        "acked": len(acked), "lost_acked": len(lost),
        "errant_trx_on_old_source": gtid_count(errant),
        "old_source_boots_read_only": bool(old_ro),
        "detect_s": round(ts["confirmed"] - t_kill, 2),
        "promote_s": round(ts["promoted"] - t_kill, 2),
        "write_gap_s": round(w["max_gap_s"], 2),
    }
    log(row)
    return row


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--modes", default="async,semisync")
    ap.add_argument("--trials", type=int, default=5)
    ap.add_argument("--threads", type=int, default=16)
    ap.add_argument("--kill-after", type=float, default=8)
    ap.add_argument("--seconds", type=float, default=22)
    ap.add_argument("--link-mbit", type=float, default=0, help="throttle source->replica link")
    ap.add_argument("--out", default=os.path.join(ROOT, "results", "exp1_failover.json"))
    a = ap.parse_args()
    rows = []
    for mode in a.modes.split(","):
        for i in range(1, a.trials + 1):
            rows.append(trial(mode, i, a.kill_after, a.seconds, a.threads, a.link_mbit))
            json.dump(rows, open(a.out, "w"), indent=1)


if __name__ == "__main__":
    main()
