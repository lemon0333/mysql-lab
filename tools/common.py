"""Shared helpers. Nodes are reached from the host through the mapped ports;
inside the docker network they know each other as mysql1..3."""
import time, pymysql

NODES = {"mysql1": 3307, "mysql2": 3308, "mysql3": 3309}
ROOT = dict(user="root", password="rootpw")


def conn(node, timeout=1.0, **kw):
    args = dict(host="127.0.0.1", port=NODES[node], connect_timeout=timeout,
                read_timeout=max(timeout, 5), write_timeout=max(timeout, 5),
                autocommit=True, cursorclass=pymysql.cursors.DictCursor, **ROOT)
    args.update(kw)
    return pymysql.connect(**args)


def q(c, sql, *a):
    with c.cursor() as cur:
        cur.execute(sql, a or None)
        try:
            return cur.fetchall()
        except pymysql.err.Error:
            return []


def one(c, sql, *a):
    r = q(c, sql, *a)
    return r[0] if r else None


def proxysql_admin():
    return pymysql.connect(host="127.0.0.1", port=6032, user="radmin", password="radmin",
                           autocommit=True, cursorclass=pymysql.cursors.DictCursor)


def now():
    return time.strftime("%H:%M:%S") + f".{int(time.time()*1000)%1000:03d}"


def log(*a):
    print(now(), *a, flush=True)
