#!/usr/bin/env python3
"""Query-burst hammer for the kill9 crash investigation (TEMP, investigation only).

Fires N curve queries through K threads (new connection per query, like the
kill9 verifier), records per-query outcome + position, and checks server
liveness before/after. Run: python hammer.py <host> <port> [concurrency]
"""
import http.client
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor

HOST = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1"
PORT = int(sys.argv[2] if len(sys.argv) > 2 else 6655)
CONC = int(sys.argv[3] if len(sys.argv) > 3 else 8)
TOTAL = int(sys.argv[4] if len(sys.argv) > 4 else 2000)
RANGE_END = int(sys.argv[5] if len(sys.argv) > 5 else 1765834500000)


def q(i):
    dev = i % 20
    sql = ("SELECT COUNT(power_kw) FROM root.perf.inv_%04d "
           "WHERE time >= 1765833000000 AND time <= %d GROUP BY TIME(1m)" % (dev, RANGE_END))
    t0 = time.perf_counter()
    try:
        conn = http.client.HTTPConnection(HOST, PORT, timeout=10)
        conn.request("POST", "/api/v1/query", body=sql.encode(),
                     headers={"Content-Length": str(len(sql.encode())), "Connection": "close"})
        r = conn.getresponse()
        d = r.read()
        conn.close()
        return (i, r.status, (time.perf_counter() - t0) * 1000.0, None)
    except Exception as e:
        return (i, None, (time.perf_counter() - t0) * 1000.0, "%s: %s" % (type(e).__name__, e))


def alive():
    try:
        c = http.client.HTTPConnection(HOST, PORT, timeout=3)
        c.request("GET", "/health")
        r = c.getresponse()
        r.read()
        c.close()
        return r.status == 200
    except Exception as e:
        return "ERR:%s" % type(e).__name__


print("before-burst alive:", alive(), flush=True)
t0 = time.time()
with ThreadPoolExecutor(max_workers=CONC) as pool:
    results = list(pool.map(q, range(TOTAL)))
el = time.time() - t0
ok = [r for r in results if r[1] == 200]
errs = [r for r in results if r[1] is None]
other = [r for r in results if r[1] not in (200, None)]
print("burst: %d queries, conc=%d, elapsed=%.1fs" % (TOTAL, CONC, el))
print("  ok=%d other_http=%d refused/err=%d" % (len(ok), len(other), len(errs)))
if errs:
    print("  first error at query index:", errs[0][0], "->", errs[0][3])
    print("  error positions (first 10):", [r[0] for r in errs[:10]])
    print("  distinct error kinds:", sorted(set(r[3].split(":")[0] for r in errs)))
if other:
    print("  first non-200 at index:", other[0][0], "status", other[0][1])
print("after-burst alive:", alive(), flush=True)
