#!/usr/bin/env python3
"""Ramp request concurrency on the public P2P endpoints until the first throttle response.

Stops the whole run at the FIRST non-200 / non-000000 answer: Binance escalates 429 -> 418
(IP ban, minutes to days) if a client keeps going after being told to back off, and the IP
it bans is yours.
"""
import json
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import requests

HEADERS = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) Chrome/130", "Content-Type": "application/json"}
DETAIL = "https://p2p.binance.com/bapi/c2c/v2/public/c2c/adv/detail"
SEARCH = "https://p2p.binance.com/bapi/c2c/v2/friendly/c2c/adv/search"
stop = threading.Event()
session = requests.Session()


def one(kind, arg):
    if stop.is_set():
        return None
    start = time.time()
    try:
        if kind == "detail":
            response = session.get(DETAIL, params={"advNo": arg}, headers=HEADERS, timeout=20)
        else:
            response = session.post(SEARCH, headers=HEADERS, timeout=20, json={"asset": "USDT", "fiat": "UAH", "tradeType": "SELL",
                                                            "page": arg, "rows": 20, "payTypes": []})
        code = response.json().get("code") if response.headers.get("content-type", "").startswith("application/json") else None
        bad = response.status_code != 200 or code != "000000"
        result = (response.status_code, code, time.time() - start, response.headers.get("retry-after"), response.text[:200] if bad else "")
    except Exception as error:  # noqa: BLE001
        result = (0, None, time.time() - start, None, str(error)[:200])
    if result[0] != 200 or result[1] != "000000":
        stop.set()
    return result


def stage(kind, concurrency, count, args):
    start = time.time()
    with ThreadPoolExecutor(concurrency) as pool:
        out = [result for result in pool.map(lambda number: one(kind, args[number % len(args)]), range(count)) if result]
    seconds = time.time() - start
    bad = [result for result in out if result[0] != 200 or result[1] != "000000"]
    latencies = sorted(result[2] for result in out)
    print(f"{kind:6} conc={concurrency:3} sent={len(out):4} in {seconds:5.1f}s = {len(out) / seconds:5.1f} req/s  "
          f"p50={latencies[len(latencies) // 2]:.2f}s p95={latencies[int(len(latencies) * .95)]:.2f}s  bad={len(bad)}", flush=True)
    for bad_result in bad[:3]:
        print("   BAD:", bad_result, flush=True)
    return not bad


if __name__ == "__main__":
    advs = [ad["adv_no"] for ad in json.load(open(sys.argv[1]))]
    plan = [("search", 1, 10), ("search", 4, 30), ("search", 8, 60), ("search", 16, 100),
            ("detail", 1, 20), ("detail", 4, 80), ("detail", 8, 160), ("detail", 16, 240),
            ("detail", 32, 320), ("detail", 64, 400)]
    only = sys.argv[2] if len(sys.argv) > 2 else None
    for kind, conc, count in [step for step in plan if not only or step[0] == only]:
        args = advs if kind == "detail" else list(range(1, 11))
        if not stage(kind, conc, count, args):
            print("throttled -> stopping all stages")
            break
        time.sleep(5)
