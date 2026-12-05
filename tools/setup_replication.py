"""Wire mysql1 as source, mysql2/3 as GTID replicas. --semisync turns on
semi-synchronous replication (AFTER_SYNC, i.e. lossless) on every node."""
import argparse
from common import conn, q, one, log, NODES


def set_semisync(c, on, timeout_ms):
    v = 1 if on else 0
    q(c, f"SET GLOBAL rpl_semi_sync_source_enabled={v}")
    q(c, f"SET GLOBAL rpl_semi_sync_replica_enabled={v}")
    q(c, "SET GLOBAL rpl_semi_sync_source_wait_point='AFTER_SYNC'")
    q(c, f"SET GLOBAL rpl_semi_sync_source_timeout={timeout_ms}")
    q(c, "SET GLOBAL rpl_semi_sync_source_wait_for_replica_count=1")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", default="mysql1")
    ap.add_argument("--semisync", action="store_true")
    ap.add_argument("--semisync-timeout-ms", type=int, default=10000)
    a = ap.parse_args()
    cs = {}
    for n in NODES:  # the entrypoint restarts mysqld once after init; wait for the real one
        for _ in range(60):
            try:
                cs[n] = conn(n, timeout=5); one(cs[n], "SELECT 1"); break
            except Exception:
                import time; time.sleep(1)
        else:
            raise SystemExit(f"{n} not reachable")
    for n, c in cs.items():
        q(c, "STOP REPLICA")
        q(c, "RESET REPLICA ALL")
        q(c, "RESET BINARY LOGS AND GTIDS")
        set_semisync(c, a.semisync, a.semisync_timeout_ms)
    src = cs[a.source]
    q(src, "SET GLOBAL super_read_only=OFF")
    q(src, "SET GLOBAL read_only=OFF")
    for n, c in cs.items():
        if n == a.source:
            continue
        q(c, f"CHANGE REPLICATION SOURCE TO SOURCE_HOST='{a.source}', SOURCE_PORT=3306, "
             "SOURCE_USER='repl', SOURCE_PASSWORD='replpw', SOURCE_AUTO_POSITION=1, "
             "SOURCE_CONNECT_RETRY=1, SOURCE_RETRY_COUNT=86400, GET_SOURCE_PUBLIC_KEY=1")
        q(c, "START REPLICA")
    q(src, "CREATE DATABASE IF NOT EXISTS lab")
    q(src, """CREATE TABLE IF NOT EXISTS lab.orders (
                id BIGINT PRIMARY KEY, writer INT NOT NULL, payload VARCHAR(200) NOT NULL,
                created_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3))""")
    # tools/ha_exporter.py writes NOW(6) here every 0.5 s to measure end-to-end lag.
    # Same name and ts column as pt-heartbeat, so ProxySQL can read it too
    # (mysql-monitor_replication_lag_use_percona_heartbeat). One row: whoever is source updates it.
    q(src, "CREATE DATABASE IF NOT EXISTS percona")
    q(src, "CREATE TABLE IF NOT EXISTS percona.heartbeat (id INT PRIMARY KEY, ts DATETIME(6) NOT NULL)")
    q(src, "GRANT SELECT ON percona.heartbeat TO 'monitor'@'%'")
    q(src, "GRANT SELECT ON percona.heartbeat TO 'app'@'%'")
    import time; time.sleep(1)
    for n, c in cs.items():
        if n == a.source:
            log(n, "SOURCE  semisync_source_status =",
                one(c, "SHOW STATUS LIKE 'Rpl_semi_sync_source_status'"))
        else:
            r = one(c, "SHOW REPLICA STATUS")
            log(n, "REPLICA io=", r["Replica_IO_Running"], "sql=", r["Replica_SQL_Running"],
                "lag=", r["Seconds_Behind_Source"])


if __name__ == "__main__":
    main()
