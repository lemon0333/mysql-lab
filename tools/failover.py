"""A small failover controller (the idea of Orchestrator / MHA, in ~150 lines).

1. detect : ping the source every --interval s; --fails misses in a row = suspect.
2. confirm: ask the replicas. If they also lost their IO thread to the source,
            it is really down (not just a network problem between us and it).
3. elect  : let every replica finish applying what it already received, then pick
            the one whose executed GTID set contains everyone else's (no data left behind).
4. promote: stop replication on it and make it writable (SET GLOBAL, not persisted).
5. repoint: point the other replicas at it with GTID auto-position.
ProxySQL needs no call: it sees read_only=0 on the new node and moves it to the writer group.
A crashed old source boots read-only (persisted), so it cannot take writes when it returns.
"""
import argparse, json, time
from common import conn, q, one, log, NODES, serve_metrics

# what the controller is doing, for Prometheus/Grafana (--metrics-port)
LIVE = {"source": None, "phases": {}, "failovers": 0}
PHASES = ["first_miss", "suspected", "confirmed", "assessed", "elected", "candidate_applied",
          "caught_up", "promoted", "repointed"]


def render_metrics():
    out = [f'lab_controller_source{{node="{LIVE["source"]}"}} 1', f"lab_failovers_total {LIVE['failovers']}"]
    out += [f'lab_failover_phase_timestamp_seconds{{phase="{p}"}} {t:.3f}' for p, t in LIVE["phases"].items()]
    return "\n".join(out) + "\n"


class Events(list):
    """events.append(("phase", t)) also updates the live metrics."""
    def append(self, x):
        super().append(x)
        LIVE["phases"][x[0]] = x[1]


def alive(node, timeout):
    try:
        c = conn(node, timeout=timeout)
        one(c, "SELECT 1")
        c.close()
        return True
    except Exception:
        return False


def current_source():
    for n in NODES:
        try:
            c = conn(n, timeout=1)
            if one(c, "SELECT @@global.read_only AS ro")["ro"] == 0:
                return n
        except Exception:
            pass
    return None


def replica_view(node, src):
    """Does this replica still see the source?"""
    try:
        r = one(conn(node, timeout=1), "SHOW REPLICA STATUS")
        if not r or r["Source_Host"] != src:
            return None
        return r["Replica_IO_Running"] == "Yes"
    except Exception:
        return None


def stop_replica_fast(c):
    """STOP REPLICA can hang for 60 s when the IO thread died in the middle of a
    transaction: the applier waits for the rest of that group, which will never arrive.
    Everything complete is already applied (we waited), so kill the applier and stop."""
    for r in q(c, "SELECT processlist_id AS id FROM performance_schema.threads "
                  "WHERE name = 'thread/sql/replica_sql' AND processlist_id IS NOT NULL"):
        try:
            q(c, f"KILL {r['id']}")
        except Exception:
            pass
    q(c, "STOP REPLICA")


def gset(c, sql, *a):
    return (one(c, sql, *a) or {}).get("g") or ""


def repoint(c, to):
    stop_replica_fast(c)
    q(c, f"CHANGE REPLICATION SOURCE TO SOURCE_HOST='{to}', SOURCE_PORT=3306, "
         "SOURCE_USER='repl', SOURCE_PASSWORD='replpw', SOURCE_AUTO_POSITION=1, "
         "SOURCE_CONNECT_RETRY=1, GET_SOURCE_PUBLIC_KEY=1")
    q(c, "START REPLICA")


def failover(src, events, policy="lossless", never=(), prefer=(), errant_check=False,
             catch_up=True, max_wait_s=120, report=None):
    """Pick and promote a new source.

    policy    lossless : nothing any replica received may be lost; wait for it if needed
              fastest  : promote the allowed replica that can take writes soonest
    never     replicas that must not become source (delayed backup replica, small box, other region)
    prefer    replicas to choose first when they are otherwise equal
    errant_check  transactions written directly on a replica (not from the old source) are
              neutralised on the candidate so they do not spread
    catch_up  if the chosen replica lacks transactions another replica has, replicate them
              from that replica first, then promote (what Orchestrator calls regrouping)
    """
    report = report if report is not None else {}
    reps = [n for n in NODES if n != src and alive(n, 1)]
    cs = {n: conn(n, timeout=2, read_timeout=max_wait_s + 30) for n in reps}
    st = {}
    src_uuid = None
    for n, c in cs.items():
        q(c, "STOP REPLICA IO_THREAD")             # stop pulling from the dead source
        r = one(c, "SHOW REPLICA STATUS")
        src_uuid = src_uuid or r["Source_UUID"]
        st[n] = {"received": r["Retrieved_Gtid_Set"].replace("\n", ""),
                 "executed": gset(c, "SELECT @@global.gtid_executed AS g").replace("\n", "")}
    x = cs[reps[0]]
    union = lambda s1, s2: gset(x, "SELECT GTID_SUBTRACT(CONCAT(%s, ',', %s), '') AS g", s1, s2) if s1 and s2 else (s1 or s2)
    sub = lambda s1, s2: gset(x, "SELECT GTID_SUBTRACT(%s, %s) AS g", s1, s2)
    for n in reps:  # everything this replica has or will have once its relay log is applied
        st[n]["has"] = union(st[n]["executed"], st[n]["received"])
        st[n]["backlog"] = _count(sub(st[n]["received"], st[n]["executed"]))
        st[n]["errant"] = sub(st[n]["executed"], f"{src_uuid}:1-9223372036854775806") if errant_check else ""
    everything = ""
    for n in reps:
        everything = union(everything, st[n]["has"])
    for n in reps:
        st[n]["missing"] = _count(sub(sub(everything, st[n]["has"]), ",".join(v["errant"] for v in st.values() if v["errant"]) or ""))
    report["candidates"] = {n: {"backlog": st[n]["backlog"], "missing": st[n]["missing"],
                                "errant": _count(st[n]["errant"])} for n in reps}
    log("candidates", report["candidates"])
    events.append(("assessed", time.time()))

    allowed = [n for n in reps if n not in never and not st[n]["errant"]]
    if not allowed:
        raise SystemExit("no replica may be promoted")
    rank = lambda n: (n not in prefer, n)
    if policy == "fastest":
        new = min(allowed, key=lambda n: (st[n]["backlog"], st[n]["missing"], rank(n)))
    else:
        new = min(allowed, key=lambda n: (st[n]["missing"] > 0 and not catch_up, n not in prefer, st[n]["missing"], n))
    report["elected"] = new
    log("elected", new, "policy", policy)
    events.append(("elected", time.time()))

    c = cs[new]
    # finish applying what the candidate itself received
    one(c, "SELECT WAIT_FOR_EXECUTED_GTID_SET(%s, %s) AS w", st[new]["received"], max_wait_s)
    events.append(("candidate_applied", time.time()))

    # neutralise errant transactions of other replicas so a catch-up does not pull them in
    for n in reps:
        if st[n]["errant"]:
            for g in _expand(st[n]["errant"]):
                q(c, "SET GTID_NEXT=%s", g); q(c, "BEGIN"); q(c, "COMMIT"); q(c, "SET GTID_NEXT='AUTOMATIC'")
            log("injected empty transactions for errant", st[n]["errant"], "from", n)

    if policy == "lossless" and catch_up and st[new]["missing"]:
        donor = max((n for n in reps if n != new), key=lambda n: _count(st[n]["has"]))
        dc = cs[donor]
        # the donor must apply its relay log so those transactions are in its own binlog
        one(dc, "SELECT WAIT_FOR_EXECUTED_GTID_SET(%s, %s) AS w", st[donor]["received"], max_wait_s)
        stop_replica_fast(dc)
        target = sub(gset(dc, "SELECT @@global.gtid_executed AS g"), st[donor]["errant"])
        log(f"catch-up: {new} replicates the missing {st[new]['missing']} trx from {donor}")
        repoint(c, donor)
        one(c, "SELECT WAIT_FOR_EXECUTED_GTID_SET(%s, %s) AS w", target, max_wait_s)
        events.append(("caught_up", time.time()))

    stop_replica_fast(c)
    q(c, "RESET REPLICA ALL")
    q(c, "SET GLOBAL super_read_only=OFF")
    q(c, "SET GLOBAL read_only=OFF")
    events.append(("promoted", time.time()))
    log("promoted", new)

    new_exec = gset(c, "SELECT @@global.gtid_executed AS g")
    report["rebuild"] = []
    for n in reps:
        if n == new:
            continue
        extra = sub(st[n]["has"], new_exec)
        if st[n]["errant"]:  # its data differs from history even if the GTIDs now look covered
            report["rebuild"].append(n)
            stop_replica_fast(cs[n])
            log(f"{n} holds errant transactions {st[n]['errant']} -> left out, rebuild it")
            continue
        if extra:   # it holds transactions the new source does not: re-pointing would diverge
            report["rebuild"].append(n)
            stop_replica_fast(cs[n])
            log(f"{n} has {_count(extra)} trx the new source lacks -> left out, rebuild it")
            continue
        repoint(cs[n], new)
        log("repointed", n, "->", new)
    events.append(("repointed", time.time()))
    return new


def _expand(gs):
    out = []
    for part in gs.replace("\n", "").split(","):
        part = part.strip()
        if not part:
            continue
        uuid, *rngs = part.split(":")
        for r in rngs:
            a_, _, b_ = r.partition("-")
            out += [f"{uuid}:{i}" for i in range(int(a_), int(b_ or a_) + 1)]
    return out


def _count(gs):
    n = 0
    for part in (gs or "").replace("\n", "").split(","):
        for r in part.strip().split(":")[1:]:
            a_, _, b_ = r.partition("-")
            n += int(b_ or a_) - int(a_) + 1
    return n


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--interval", type=float, default=0.5)
    ap.add_argument("--fails", type=int, default=3)
    ap.add_argument("--confirm-timeout", type=float, default=8.0)
    ap.add_argument("--once", action="store_true", help="exit after one failover")
    ap.add_argument("--events", default=None, help="write the timeline here (json)")
    ap.add_argument("--policy", choices=["lossless", "fastest"], default="lossless")
    ap.add_argument("--never", default="", help="comma list of replicas that must not be promoted")
    ap.add_argument("--prefer", default="", help="comma list of replicas to prefer")
    ap.add_argument("--errant-check", action="store_true")
    ap.add_argument("--no-catch-up", action="store_true")
    ap.add_argument("--max-wait", type=float, default=120)
    ap.add_argument("--metrics-port", type=int, default=0, help="expose controller metrics (e.g. 9202)")
    a = ap.parse_args()
    if a.metrics_port:
        serve_metrics(a.metrics_port, render_metrics)
    src = current_source()
    LIVE["source"] = src
    log("watching source", src)
    misses, events = 0, Events()
    while True:
        if alive(src, a.interval):
            misses = 0
            time.sleep(a.interval)
            continue
        misses += 1
        if misses == 1:
            events.append(("first_miss", time.time()))
        if misses < a.fails:
            time.sleep(a.interval)
            continue
        log(f"source {src} missed {misses} checks -> asking replicas")
        events.append(("suspected", time.time()))
        deadline = time.time() + a.confirm_timeout
        confirmed = False
        while time.time() < deadline:
            views = [replica_view(n, src) for n in NODES if n != src]
            if views and all(v is False for v in views if v is not None) and any(v is False for v in views):
                confirmed = True
                break
            if alive(src, a.interval):
                break
            time.sleep(0.2)
        if alive(src, a.interval):
            log("source is back, no failover"); misses = 0; continue
        if not confirmed:
            # only the controller lost the source: the replicas still see it (or cannot be asked).
            # Promoting now would give two writable sources, so do nothing.
            log("replicas do not confirm the source is down -> no failover"); misses = 0; continue
        events.append(("confirmed", time.time()))
        log("replicas confirm the source is down")
        report = {}
        new = failover(src, events, policy=a.policy, never=[x for x in a.never.split(",") if x],
                       prefer=[x for x in a.prefer.split(",") if x], errant_check=a.errant_check,
                       catch_up=not a.no_catch_up, max_wait_s=a.max_wait, report=report)
        LIVE["failovers"] += 1
        if a.events:
            json.dump({"old": src, "new": new, "events": events, "report": report}, open(a.events, "w"))
        if a.once:
            return
        src, misses, events = new, 0, Events()
        LIVE["source"] = src


if __name__ == "__main__":
    main()
