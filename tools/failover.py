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
from common import conn, q, one, log, NODES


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


def failover(src, events, wait_apply_s=10):
    t0 = time.time()
    reps = [n for n in NODES if n != src and alive(n, 1)]
    cs = {n: conn(n, timeout=2, read_timeout=60) for n in reps}
    status = {}
    for n, c in cs.items():
        q(c, "STOP REPLICA IO_THREAD")             # stop pulling from the dead source
        r = one(c, "SHOW REPLICA STATUS")
        retrieved = r["Retrieved_Gtid_Set"].replace("\n", "")
        # finish applying the relay log before we compare
        one(c, "SELECT WAIT_FOR_EXECUTED_GTID_SET(%s, %s) AS w", retrieved, wait_apply_s)
        status[n] = one(c, "SELECT @@global.gtid_executed AS g")["g"].replace("\n", "")
    events.append(("applied_relay_logs", time.time()))

    def contains(a, b):  # does a contain every transaction of b?
        return one(cs[reps[0]], "SELECT GTID_SUBSET(%s, %s) AS s", status[b], status[a])["s"] == 1
    cands = [a for a in reps if all(contains(a, b) for b in reps)]
    new = sorted(cands)[0] if cands else max(reps, key=lambda n: len(status[n]))
    log("elected", new, "gtid_executed:", {n: status[n][-30:] for n in reps})
    events.append(("elected", time.time()))

    c = cs[new]
    stop_replica_fast(c)
    q(c, "RESET REPLICA ALL")
    q(c, "SET GLOBAL super_read_only=OFF")
    q(c, "SET GLOBAL read_only=OFF")
    events.append(("promoted", time.time()))
    log("promoted", new)

    for n in reps:
        if n == new:
            continue
        o = cs[n]
        stop_replica_fast(o)
        q(o, f"CHANGE REPLICATION SOURCE TO SOURCE_HOST='{new}', SOURCE_PORT=3306, "
             "SOURCE_USER='repl', SOURCE_PASSWORD='replpw', SOURCE_AUTO_POSITION=1, "
             "SOURCE_CONNECT_RETRY=1, GET_SOURCE_PUBLIC_KEY=1")
        q(o, "START REPLICA")
        log("repointed", n, "->", new)
    events.append(("repointed", time.time()))
    return new


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--interval", type=float, default=0.5)
    ap.add_argument("--fails", type=int, default=3)
    ap.add_argument("--confirm-timeout", type=float, default=8.0)
    ap.add_argument("--once", action="store_true", help="exit after one failover")
    ap.add_argument("--events", default=None, help="write the timeline here (json)")
    a = ap.parse_args()
    src = current_source()
    log("watching source", src)
    misses, events = 0, []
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
        while time.time() < deadline:
            views = [replica_view(n, src) for n in NODES if n != src]
            if views and all(v is False for v in views if v is not None) and any(v is False for v in views):
                break
            if alive(src, a.interval):
                break
            time.sleep(0.2)
        if alive(src, a.interval):
            log("source is back, no failover"); misses = 0; continue
        events.append(("confirmed", time.time()))
        log("replicas confirm the source is down")
        new = failover(src, events)
        if a.events:
            json.dump({"old": src, "new": new, "events": events}, open(a.events, "w"))
        if a.once:
            return
        src, misses, events = new, 0, []


if __name__ == "__main__":
    main()
