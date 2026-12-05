#!/usr/bin/env python3
"""Fetch Binance P2P ads for a fiat (default UAH) together with their descriptions.

No API key needed. Both endpoints are the public ones the p2p.binance.com web page uses
(unofficial, undocumented; may change without notice):

  POST /bapi/c2c/v2/friendly/c2c/adv/search      list, 20 rows/page max
  GET  /bapi/c2c/v2/public/c2c/adv/detail?advNo=  one ad, incl. `remarks`

Trap (measured 2026-11-20): the search list ALWAYS returns `remarks: null` (0 of 20),
even for ads that have a description. The text exists only in the detail call, so this
costs one extra request per ad.

Rate limits, measured 2026-11-20 from one home IP (tools/ratetest.py; no rate-limit headers are sent,
it is CloudFront with no x-mbx-used-weight, so they can only be measured):
  search: 11 req/s sustained for 18s = fine; ~20 req/s -> HTTP 429 code 000003 "this request
          has trigger rate limiter" after ~26 requests. Lifted again in < 30s.
  detail: no throttle up to 127 req/s (400 requests, conc 64), all CloudFront cache misses, so
          the backend really served them. Not pushed further.
Defaults stay well under both. A 429 waits THROTTLE_PAUSE_S before the retry; never ignore it, Binance
escalates repeated 429s to 418 (IP ban), and a 403 or 418 stops the run (Refused).

Side semantics: request `tradeType` is from the TAKER's view. `--side buy` = ads where
you buy crypto (the advertiser sells; the ad itself reports tradeType SELL).

The official SAPI (/sapi/v1/c2c/...) is only for your OWN order history and needs a key;
it cannot list the market's ads.
"""
import argparse
import csv
import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import requests

from envfile import load_env

load_env()  # P2P_ASSET / P2P_FIAT defaults from .env

BASE = "https://p2p.binance.com"
SEARCH = BASE + "/bapi/c2c/v2/friendly/c2c/adv/search"
DETAIL = BASE + "/bapi/c2c/v2/public/c2c/adv/detail"
HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130 Safari/537.36",
    "Content-Type": "application/json",
    "Accept": "application/json",
}
PAGE_ROWS = 20  # the endpoint caps rows at 20; larger values return an error


class Refused(RuntimeError):
    """HTTP 403 / 418: Binance refused this IP. Never retried: retrying into a ban extends it."""


THROTTLE_PAUSE_S = 60  # after a 429; the measured lift is < 30 s, and the service pauses as long


def _request(session, method, url, retries=4, **request_args):
    for attempt in range(retries):
        try:
            response = session.request(method, url, headers=HEADERS, timeout=20, **request_args)
            if response.status_code in (403, 418):
                raise Refused(f"HTTP {response.status_code} from Binance: stop and wait before running again")
            if response.status_code == 429 or response.status_code >= 500:
                raise requests.HTTPError(f"HTTP {response.status_code}", response=response)
            body = response.json()
            if body.get("code") != "000000":
                raise RuntimeError(f"API code={body.get('code')} msg={body.get('message')}")
            return body
        except Refused:
            raise
        except Exception as error:  # noqa: BLE001 - network errors, 429, 5xx, a bad body
            if attempt == retries - 1:
                raise
            throttled = getattr(getattr(error, "response", None), "status_code", None) == 429
            wait = THROTTLE_PAUSE_S if throttled else 2 ** attempt
            print(f"  retry {attempt + 1} for {url.rsplit('/', 1)[-1]}: {error}; sleep {wait}s", file=sys.stderr)
            time.sleep(wait)


def search_ads(session, asset, fiat, side, pay_types, amount, limit):
    ads, page = [], 1
    while True:
        payload = {
            "asset": asset, "fiat": fiat, "tradeType": side,
            "page": page, "rows": PAGE_ROWS, "payTypes": pay_types,
            "publisherType": None,
        }
        if amount:
            payload["transAmount"] = str(amount)
        body = _request(session, "POST", SEARCH, json=payload)
        rows = body.get("data") or []
        ads.extend(rows)
        total = body.get("total") or 0
        print(f"  {side} page {page}: {len(rows)} ads (total {total})", file=sys.stderr)
        if not rows or len(ads) >= total or (limit and len(ads) >= limit):
            break
        page += 1
        time.sleep(0.3)
    return ads[:limit] if limit else ads


def fetch_detail(session, adv_no, delay):
    time.sleep(delay)
    try:
        return _request(session, "GET", DETAIL, params={"advNo": adv_no}).get("data") or {}
    except Refused:  # a ban stops the run; per-item handling would keep hammering it
        raise
    except Exception as error:  # noqa: BLE001 - one bad ad must not kill the run
        print(f"  detail failed for {adv_no}: {error}", file=sys.stderr)
        return {}


def ms_to_iso(millis):
    return datetime.fromtimestamp(millis / 1000, timezone.utc).isoformat(timespec="seconds") if millis else None


def flatten(row, detail, side):
    adv, user = row["adv"], row["advertiser"]
    return {
        "side_for_you": side,  # BUY = you buy crypto from this advertiser
        "adv_no": adv["advNo"],
        "asset": adv["asset"],
        "fiat": adv["fiatUnit"],
        "price": adv["price"],
        "available": adv.get("tradableQuantity") or adv.get("surplusAmount"),
        "min_fiat": adv.get("minSingleTransAmount"),
        "max_fiat": adv.get("dynamicMaxSingleTransAmount") or adv.get("maxSingleTransAmount"),
        "pay_methods": [method.get("tradeMethodName") or method.get("identifier") for method in adv.get("tradeMethods", [])],
        "pay_time_limit_min": adv.get("payTimeLimit"),
        "description": detail.get("remarks"),
        "auto_reply": detail.get("autoReplyMsg"),
        "buyer_reg_days_min": detail.get("buyerRegDaysLimit"),
        "buyer_kyc_required": detail.get("buyerKycLimit"),
        "tags": [tag.get("tagNameContent") for tag in (detail.get("adTradeInstructionTagInfoRets") or [])],
        "created": ms_to_iso(detail.get("createTime")),
        "updated": ms_to_iso(detail.get("advUpdateTime")),
        "advertiser": user.get("nickName"),
        "advertiser_id": user.get("userNo"),
        "user_type": user.get("userType"),
        "month_orders": user.get("monthOrderCount"),
        "month_finish_rate": user.get("monthFinishRate"),
        "positive_rate": user.get("positiveRate"),
        "url": f"{BASE}/advertiserDetail?advertiserNo={user.get('userNo')}",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--fiat", default=os.environ.get("P2P_FIAT", "UAH"))
    parser.add_argument("--asset", default=os.environ.get("P2P_ASSET", "USDT"), help="USDT, BTC, ETH, BNB, FDUSD, ...")
    parser.add_argument("--side", choices=["buy", "sell", "both"], default="both",
                    help="from YOUR point of view (buy = you buy crypto)")
    parser.add_argument("--pay", action="append", default=[], help="payment filter, e.g. Monobank, PrivatBank (repeatable)")
    parser.add_argument("--amount", type=float, help="only ads that accept this fiat amount")
    parser.add_argument("--limit", type=int, default=0, help="max ads per side (0 = all)")
    parser.add_argument("--workers", type=int, default=2, help="parallel detail requests")
    parser.add_argument("--delay", type=float, default=0.25, help="sleep before each detail request, s")
    parser.add_argument("--out", default="ads", help="output basename; writes .json and .csv")
    parser.add_argument("--print", dest="show", action="store_true", help="print ads with descriptions")
    args = parser.parse_args()

    sides = ["BUY", "SELL"] if args.side == "both" else [args.side.upper()]
    session = requests.Session()
    result = []
    for side in sides:
        print(f"[{side}] searching {args.asset}/{args.fiat} ...", file=sys.stderr)
        rows = search_ads(session, args.asset, args.fiat, side, args.pay, args.amount, args.limit)
        print(f"[{side}] fetching {len(rows)} descriptions ...", file=sys.stderr)
        with ThreadPoolExecutor(args.workers) as pool:
            details = list(pool.map(lambda row: fetch_detail(session, row["adv"]["advNo"], args.delay), rows))
        result += [flatten(row, detail, side) for row, detail in zip(rows, details)]

    with open(args.out + ".json", "w", encoding="utf-8") as out_file:
        json.dump(result, out_file, ensure_ascii=False, indent=1)
    with open(args.out + ".csv", "w", encoding="utf-8-sig", newline="") as out_file:  # BOM so Excel reads Cyrillic
        writer = csv.DictWriter(out_file, fieldnames=list(result[0].keys()) if result else ["adv_no"])
        writer.writeheader()
        for row in result:
            writer.writerow({key: "; ".join(value) if isinstance(value, list) else value for key, value in row.items()})

    with_desc = sum(1 for row in result if row["description"])
    print(f"done: {len(result)} ads, {with_desc} with description -> {args.out}.json / {args.out}.csv", file=sys.stderr)

    if args.show:
        for row in result:
            print(f"\n=== {row['side_for_you']} {row['asset']} @ {row['price']} {row['fiat']} | {row['min_fiat']}-{row['max_fiat']} | "
                  f"{row['advertiser']} ({row['month_orders']} ord, {row['month_finish_rate']}) | {', '.join(row['pay_methods'])}")
            print(row["description"] or "(no description)")


if __name__ == "__main__":
    main()
