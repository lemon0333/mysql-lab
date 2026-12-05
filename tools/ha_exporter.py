"""Replication-safety exporter: the numbers a failover decision needs, as Prometheus metrics.

mysqld_exporter shows what each server reports about itself (up, read_only,
Seconds_Behind_Source). This exporter compares the servers with each other:

  lab_replica_not_received_trx   transactions the source committed that this replica has not received
  lab_replica_not_applied_trx    received (in the relay log) but not applied yet
  lab_heartbeat_lag_seconds      true end-to-end delay: the source writes NOW(6) every 0.5 s,
                                 the replica's copy shows how old its newest data is (pt-heartbeat idea)
  lab_seconds_behind_source      what the replica itself reports, for comparison
  lab_errant_trx                 transactions on a replica that the source never had
  lab_rpo_exposure_trx           if the source died right now, how many of its transactions
                                 no replica has = what a failover would lose (live RPO)

Runs inside the compose network (nodes are mysql1..3:3306) or on the host (--host-ports).
"""
import argparse, http.server, threading, time, pymysql

NODES = ["mysql1", "mysql2", "mysql3"]
HOST_PORTS = {"mysql1": 3307, "mysql2": 3308, "mysql3": 3309}
STATE = {"text": "", "lock": threading.Lock()}


def connect(node, host_ports):
    host, port = ("127.0.0.1", HOST_PORTS[node]) if host_ports else (node, 3306)
    return pymysql.connect(host=host, port=port, user="root", password="rootpw", autocommit=True,
                           connect_timeout=0.5, read_timeout=2, write_timeout=2,
                           cursorclass=pymysql.cursors.DictCursor)


def one(c, sql, *a):
    with c.cursor() as cur:
        cur.execute(sql, a or None)
        return cur.fetchone()


def count(gs):
    n = 0
    for part in (gs or "").replace("\n", "").split(","):
        for r in part.strip().split(":")[1:]:
            a, _, b = r.partition("-")
            n += int(b or a) - int(a) + 1
    return n


class Conns:
    def __init__(self, host_ports):
        self.c, self.hp = {}, host_ports

    def get(self, n):
        if n not in self.c:
            self.c[n] = connect(n, self.hp)
        return self.c[n]

    def drop(self, n):
        c = self.c.pop(n, None)
        try:
            c and c.close()
        except Exception:
            pass


def collect(cs):
    out = []
    m = lambda name, node, v: out.append(f'{name}{{instance="{node}"}} {v}')
    st = {}
    # read the source first: anything committed after this is not counted against the replicas
    for n in NODES:
        try:
            c = cs.get(n)
            ro = one(c, "SELECT @@global.read_only AS ro, @@global.gtid_executed AS g")
            st[n] = {"writable": ro["ro"] == 0, "executed": ro["g"].replace("\n", "")}
        except Exception:
            cs.drop(n)
            st[n] = None
    writers = [n for n in NODES if st[n] and st[n]["writable"]]
    src = writers[0] if len(writers) == 1 else None
    if src:
        try:
            c = cs.get(src)
            one(c, "INSERT INTO percona.heartbeat (id, ts) VALUES (1, NOW(6)) "
                   "ON DUPLICATE KEY UPDATE ts = NOW(6)")
            st[src]["executed"] = one(c, "SELECT @@global.gtid_executed AS g")["g"].replace("\n", "")
        except Exception:
            cs.drop(src)
    union_has = ""
    for n in NODES:
        s = st[n]
        m("lab_node_up", n, int(s is not None))
        if s is None:
            continue
        m("lab_node_writable", n, int(s["writable"]))
        m("lab_gtid_executed_trx", n, count(s["executed"]))
        if s["writable"]:
            m("lab_semisync_source_on", n, _semisync(cs.get(n)))
            continue
        try:
            c = cs.get(n)
            r = one(c, "SHOW REPLICA STATUS")
            if not r:
                continue
            recv = r["Retrieved_Gtid_Set"].replace("\n", "")
            # executed is read after the relay log position, so in-flight events do not count as backlog
            s["executed"] = one(c, "SELECT @@global.gtid_executed AS g")["g"].replace("\n", "")
            has = one(c, "SELECT GTID_SUBTRACT(CONCAT(%s, IF(%s = '', '', ','), %s), '') AS g",
                      s["executed"], recv, recv)["g"]
            m("lab_replica_io_running", n, int(r["Replica_IO_Running"] == "Yes"))
            m("lab_replica_sql_running", n, int(r["Replica_SQL_Running"] == "Yes"))
            sbs = r["Seconds_Behind_Source"]
            m("lab_seconds_behind_source", n, "NaN" if sbs is None else sbs)
            m("lab_replica_not_applied_trx", n,
              count(one(c, "SELECT GTID_SUBTRACT(%s, %s) AS g", recv, s["executed"])["g"]))
            hb = one(c, "SELECT TIMESTAMPDIFF(MICROSECOND, ts, NOW(6)) / 1e6 AS l FROM percona.heartbeat WHERE id = 1")
            if hb:
                m("lab_heartbeat_lag_seconds", n, float(hb["l"]))
            if src:
                m("lab_replica_not_received_trx", n,
                  count(one(c, "SELECT GTID_SUBTRACT(%s, %s) AS g", st[src]["executed"], has)["g"]))
                m("lab_errant_trx", n,
                  count(one(c, "SELECT GTID_SUBTRACT(%s, %s) AS g", s["executed"], st[src]["executed"])["g"]))
                union_has = has if not union_has else one(
                    c, "SELECT GTID_SUBTRACT(CONCAT(%s, ',', %s), '') AS g", union_has, has)["g"]
        except Exception:
            cs.drop(n)
    out.append(f"lab_writable_nodes {len(writers)}")
    if src and union_has:
        c = cs.get(src)
        out.append(f'lab_rpo_exposure_trx{{source="{src}"}} '
                   f'{count(one(c, "SELECT GTID_SUBTRACT(%s, %s) AS g", st[src]["executed"], union_has)["g"])}')
    out.append(f"lab_exporter_last_scrape_timestamp_seconds {time.time():.3f}")
    return "\n".join(out) + "\n"


def _semisync(c):
    r = one(c, "SHOW GLOBAL STATUS LIKE 'Rpl_semi_sync_source_status'")
    return int(bool(r) and r["Value"] == "ON")


class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        with STATE["lock"]:
            body = STATE["text"].encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=9105)
    ap.add_argument("--interval", type=float, default=0.5)
    ap.add_argument("--host-ports", action="store_true", help="reach nodes via 127.0.0.1:3307-3309")
    a = ap.parse_args()
    threading.Thread(target=http.server.ThreadingHTTPServer(("", a.port), H).serve_forever, daemon=True).start()
    cs = Conns(a.host_ports)
    while True:
        t = time.time()
        try:
            text = collect(cs)
        except Exception as e:
            text = f"# collect failed: {e}\n"
        with STATE["lock"]:
            STATE["text"] = text
        time.sleep(max(0, a.interval - (time.time() - t)))


if __name__ == "__main__":
    main()
