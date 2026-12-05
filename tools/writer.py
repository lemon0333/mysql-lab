"""Write load through ProxySQL and remember exactly which inserts were acknowledged.
After a failover we can then ask: which acknowledged writes are missing (lost)?"""
import argparse, json, threading, time, pymysql
from common import serve_metrics

LIVE = {"ok": 0, "err": 0, "last_ok": 0.0, "lock": threading.Lock()}


def worker(wid, stop, out, delay):
    acked, errors, seq, c = [], [], 0, None
    while not stop.is_set():
        try:
            if c is None:
                c = pymysql.connect(host="127.0.0.1", port=6033, user="app", password="apppw",
                                    autocommit=True, connect_timeout=1, read_timeout=3, write_timeout=3)
            rid = wid * 1_000_000_000 + seq
            with c.cursor() as cur:
                cur.execute("INSERT INTO lab.orders(id, writer, payload) VALUES (%s,%s,%s)",
                            (rid, wid, "x" * 100))
            t = time.time()
            acked.append((rid, t))
            with LIVE["lock"]:
                LIVE["ok"] += 1; LIVE["last_ok"] = t
            seq += 1
        except Exception as e:
            errors.append((time.time(), str(e)[:80]))
            with LIVE["lock"]:
                LIVE["err"] += 1
            seq += 1  # the id may or may not have been written; never reuse it
            try:
                c and c.close()
            except Exception:
                pass
            c = None
            time.sleep(0.05)
        if delay:
            time.sleep(delay)
    out[wid] = {"acked": acked, "errors": errors}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--seconds", type=float, default=20)
    ap.add_argument("--delay", type=float, default=0.0)
    ap.add_argument("--out", default="writer.json")
    ap.add_argument("--metrics-port", type=int, default=0, help="expose app-side metrics (e.g. 9201)")
    a = ap.parse_args()
    if a.metrics_port:
        serve_metrics(a.metrics_port, lambda: (
            f"lab_app_writes_ok_total {LIVE['ok']}\nlab_app_write_errors_total {LIVE['err']}\n"
            f"lab_app_last_ok_write_timestamp_seconds {LIVE['last_ok']:.3f}\n"))
    stop, out = threading.Event(), {}
    ts = [threading.Thread(target=worker, args=(i + 1, stop, out, a.delay)) for i in range(a.threads)]
    [t.start() for t in ts]
    time.sleep(a.seconds)
    stop.set()
    [t.join() for t in ts]
    acked = sorted((x for w in out.values() for x in w["acked"]), key=lambda x: x[1])  # by ack time
    errors = sorted(x for w in out.values() for x in w["errors"])
    times = [t for _, t in acked]
    gap = max(((b - a_, a_, b) for a_, b in zip(times, times[1:])), default=(0, 0, 0))
    json.dump({"acked_ids": [i for i, _ in acked], "acked_times": times, "errors": errors,
               "max_gap_s": gap[0], "gap_from": gap[1], "gap_to": gap[2]}, open(a.out, "w"))
    print(f"acked={len(acked)} errors={len(errors)} longest write gap={gap[0]:.2f}s")


if __name__ == "__main__":
    main()
