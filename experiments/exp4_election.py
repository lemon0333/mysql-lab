"""Experiment 4: which replica should become the new source? It depends on the situation.

4a  'received the most' vs 'can take writes soonest'
    mysql2 received everything but its applier is stuck behind a long lock (released 20 s after the crash);
    mysql3's link is congested, so it received less but has applied all of it.
    lossless policy -> wait for mysql2;   fastest policy -> promote mysql3 now and lose what only mysql2 had.
4b  the preferred replica lacks data
    mysql3 has the most data but must never be promoted (e.g. a delayed backup replica or a small box);
    mysql2's link is congested. catch-up: mysql2 first copies the missing trx from mysql3, then is promoted.
4c  a contaminated replica
    someone wrote a row directly on mysql3 (errant GTID), and mysql3 also has the most data.
    naive election promotes mysql3 and the bad row spreads; the errant check neutralises it.
"""
import argparse, json, os, subprocess, sys, threading, time
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "tools"))
sys.path.insert(0, os.path.dirname(__file__))
from common import conn, q, one, log
import exp1_failover as e1

ROOT = e1.ROOT
DC = e1.DC
docker = DC[:-1] if DC[-1] == "compose" else ["docker"]


def cid(n):
    return subprocess.run([*DC, "ps", "-q", n], cwd=ROOT, capture_output=True, text=True).stdout.strip()


def ip(n):
    return subprocess.run([*docker, "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", cid(n)],
                          capture_output=True, text=True).stdout.strip()


def throttle(to_nodes, mbit=4):
    cmds = ["tc qdisc add dev eth0 root handle 1: htb default 20 r2q 1",
            f"tc class add dev eth0 parent 1: classid 1:10 htb rate {mbit}mbit",
            "tc class add dev eth0 parent 1: classid 1:20 htb rate 10gbit"]
    cmds += [f"tc filter add dev eth0 protocol ip parent 1:0 prio 1 u32 match ip dst {ip(n)}/32 flowid 1:10" for n in to_nodes]
    subprocess.run([*docker, "run", "--rm", "--net", f"container:{cid('mysql1')}", "--cap-add", "NET_ADMIN",
                    "nicolaka/netshoot", "sh", "-c", " && ".join(cmds)], check=True,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def run(name, setup, fo_args, kill_after=8, seconds=24, release_after_kill=None, lock_node=None):
    subprocess.run(["experiments/lab_reset.sh"], cwd=ROOT, check=True, stdout=subprocess.DEVNULL)
    setup()
    ev, wo = f"/tmp/ev4_{name}.json", f"/tmp/w4_{name}.json"
    for f in (ev, wo):
        if os.path.exists(f):
            os.remove(f)
    locker = None
    if lock_node:
        locker = conn(lock_node, read_timeout=600)
        q(locker, "LOCK TABLES lab.orders READ")
    fo = subprocess.Popen([sys.executable, "tools/failover.py", "--once", "--events", ev, *fo_args],
                          cwd=ROOT, stdout=open(f"/tmp/fo4_{name}.log", "w"), stderr=subprocess.STDOUT)
    time.sleep(1)
    wr = subprocess.Popen([sys.executable, "tools/writer.py", "--threads", "16", "--seconds", str(seconds),
                           "--out", wo], cwd=ROOT, stdout=subprocess.DEVNULL)
    time.sleep(kill_after)
    t_kill = time.time()
    subprocess.run([*DC, "kill", "mysql1"], cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    if locker:
        def release():
            time.sleep(release_after_kill)
            q(locker, "UNLOCK TABLES")
        threading.Thread(target=release, daemon=True).start()
    wr.wait(); fo.wait(timeout=300)
    time.sleep(2)
    e = json.load(open(ev)); w = json.load(open(wo))
    c = conn(e["new"], timeout=3)
    present = {r["id"] for r in q(c, "SELECT id FROM lab.orders")}
    acked_before = [i for i, t in zip(w["acked_ids"], w["acked_times"]) if t < t_kill]
    ts = dict(e["events"])
    row = {"scenario": name, "args": " ".join(fo_args), "elected": e["new"],
           "candidates": e["report"]["candidates"], "rebuild": e["report"]["rebuild"],
           "acked_before_crash": len(acked_before),
           "lost_acked": sum(1 for i in acked_before if i not in present),
           "errant_row_on_new_source": -1 in present,
           "write_gap_s": round(w["max_gap_s"], 2),
           "promote_after_crash_s": round(ts["promoted"] - t_kill, 2)}
    log(row)
    return row


def errant_on(node):
    def f():
        c = conn(node)
        q(c, "SET GLOBAL super_read_only=OFF")
        q(c, "INSERT INTO lab.orders(id, writer, payload) VALUES (-1, -1, 'written directly on a replica')")
        q(c, "SET GLOBAL super_read_only=ON")
    return f


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", default="4a,4b,4c")
    ap.add_argument("--out", default=os.path.join(ROOT, "results", "exp4_election.json"))
    a = ap.parse_args()
    rows = []
    if "4a" in a.only:
        for pol in ("lossless", "fastest"):
            rows.append(run(f"4a_{pol}", lambda: throttle(["mysql3"]), ["--policy", pol],
                            lock_node="mysql2", release_after_kill=20))
            json.dump(rows, open(a.out, "w"), indent=1)
    if "4b" in a.only:
        rows.append(run("4b_catchup", lambda: throttle(["mysql2"]), ["--never", "mysql3"]))
        rows.append(run("4b_no_catchup", lambda: throttle(["mysql2"]), ["--never", "mysql3", "--no-catch-up"]))
        json.dump(rows, open(a.out, "w"), indent=1)
    if "4c" in a.only:
        def setup():
            errant_on("mysql3")(); throttle(["mysql2"])
        rows.append(run("4c_naive", setup, []))
        rows.append(run("4c_errant_check", setup, ["--errant-check"]))
        json.dump(rows, open(a.out, "w"), indent=1)


if __name__ == "__main__":
    main()
