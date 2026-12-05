#!/usr/bin/env python3
"""Record every ad seen and every advertiser behind it; fetch seller stats for PASSED ads.

Run after p2p_filter.py on its output:  python3 p2p_stats.py data/ads_filtered.json [more.json ...]
Kept separate from p2p_uah.py / p2p_filter.py on purpose: it only READS their JSON output, so
the recorder can change without touching the fetcher or the rules.

What it keeps (JSON now, a DB later -- every file maps to one table):
  records/ads.json          adv_no -> latest state + every VERSION of the ad. A version is one
                            (description text, type, bucket) the ad carried; editing the text
                            or the filter re-classifying it starts a new version.
  records/ad_events.jsonl   append-only log: "new" (first sight, full record) and "changed"
                            (field -> [old, new]). `available` is NOT tracked: it moves on every
                            trade and would flood the log; its latest value is in ads.json.
  records/texts.json        sha256 -> description text, stored once (templates repeat).
  records/advertisers.json  userNo -> derived summary, rebuilt from ads.json every run: nick
                            history, distinct ads, versions per ad TYPE (e.g. "this
                            seller posted 99 'many transactions' ads"), per bucket, latest stats.
  records/stats/<userNo>/<UTC>.json  raw seller snapshot (profile + review counts), append-only.

Ad TYPE comes from the filter's extracted FIELDS (payments / destination / third-party /
receipts), not from wording, so two differently phrased "many transfers" ads count as one type.
Exact wording is kept as desc_sha, so tools/templates.py clusters can be joined in later.

Filter buckets since v7: pass / review / business / reject. sellers.json (owned by
p2p_filter.py; advertisers.json shows its status as a read-only view) has two statuses:
  "flagged" -- auto-set for bait sellers; TRACKING ONLY. Their other ads are filtered normally;
               only the bait ad is rejected (reason "BAIT: ..."). Every ad carries
               ad["seller_flag"] ("HEAVY FLAG: ..." or None), recorded here as a tracked field.
  "blocked" -- set by hand only; ads come through as filter=None + reasons
               ["blocked seller (...)"] and get type "blocked_seller".

Seller stats are fetched only for advertisers with a PASS ad in this run, and only if their
last snapshot is older than STATS_TTL_HOURS: the data barely changes, so at most once per 6h.

Public endpoints only (no key, no login), checked 2026-11-20:
  GET  /bapi/c2c/v2/friendly/c2c/user/profile-and-ads-list?userNo=    profile + all online ads
  POST /bapi/c2c/v1/friendly/c2c/review/user-review-statistics {"userNo"}   review COUNTS only
Individual review texts need a login and no documented endpoint exists, official or not
(searched 2026-11-20), so they are not collected.
"""
import argparse
import fcntl
import hashlib
import json
import os
import sys
import time
from collections import Counter
from datetime import datetime, timedelta, timezone

import requests

HERE = os.path.dirname(os.path.abspath(__file__))
REC = os.environ.get("P2P_RECORDS", os.path.join(HERE, "records"))  # override for tests
ADS = os.path.join(REC, "ads.json")
EVENTS = os.path.join(REC, "ad_events.jsonl")
TEXTS = os.path.join(REC, "texts.json")
ADVERTISERS = os.path.join(REC, "advertisers.json")
STATS_DIR = os.path.join(REC, "stats")
SELLERS = os.environ.get("P2P_SELLERS", os.path.join(HERE, "sellers.json"))  # owned by p2p_filter.py; read only
STATS_TTL_HOURS = 6
SCHEMA_VERSION = 2

try:  # one source of truth for "few payments"; fall back if the filter module moves
    from p2p_filter import MAX_PAYMENTS
except Exception:  # noqa: BLE001
    MAX_PAYMENTS = 10

BASE = "https://p2p.binance.com"
PROFILE = BASE + "/bapi/c2c/v2/friendly/c2c/user/profile-and-ads-list"
REVIEW_STATS = BASE + "/bapi/c2c/v1/friendly/c2c/review/user-review-statistics"
HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130 Safari/537.36",
    "Content-Type": "application/json",
    "Accept": "application/json",
    "clienttype": "web",
}
# Fields whose change is logged as an event. Everything else is still in ads.json (latest).
TRACKED = ("price", "min_fiat", "max_fiat", "pay_methods", "pay_time_limit_min", "auto_reply",
           "desc_sha", "type", "bucket", "reasons", "buyer_reg_days_min", "buyer_kyc_required", "tags",
           "stated_rate",  # rate named in the text vs listed price = the bait signal
           "seller_flag")  # "HEAVY FLAG: ..." from p2p_filter (sellers.json); None -> text = flagged-on event
LATEST_ONLY = ("available", "updated", "created", "month_orders", "month_finish_rate", "positive_rate", "user_type")


def now():
    return datetime.now(timezone.utc)


def iso(moment):
    return moment.isoformat(timespec="seconds")


def load(path, default):
    try:
        with open(path, encoding="utf-8") as json_file:
            return json.load(json_file)
    except FileNotFoundError:
        return default


def save(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as json_file:
        json.dump(obj, json_file, ensure_ascii=False, indent=1)
    os.replace(tmp, path)  # atomic: a killed run never leaves a half-written file


def ad_type(row):
    """Meaning-based type key from the filter's extraction (row["filter"]).

    filter is None in three cases (filter v7), told apart here so they do not
    all collapse into one bogus type: no description; seller blocked in sellers.json (the
    filter skips extraction, reasons[0] starts "blocked seller"); not extracted yet
    (--cached-only runs). Each new field is appended only when present, so pre-v7
    extractions keep their old key instead of all gaining "|acct=None".
    """
    fields = row.get("filter")
    if not fields:
        if not (row.get("description") or "").strip():
            return "no_description"
        if any(str(reason).startswith("blocked seller") for reason in row.get("reasons") or []):
            return "blocked_seller"
        return "not_extracted"
    pay, max_count = fields.get("payments"), fields.get("max_payments")
    if pay in ("bounded", "several"):  # v8 renamed bounded -> several; old records keep "bounded"
        # v12 gives no number: "several" itself means <= MAX_PAYMENTS (over that is "over_10")
        pay = f"bounded<={MAX_PAYMENTS}" if max_count is None or max_count <= MAX_PAYMENTS else f"bounded>{MAX_PAYMENTS}"
    key = (f"pay={pay}|dest={fields.get('destination')}|3rd={fields.get('third_party_payers')}"
           f"|rcpt={fields.get('receipts')}")
    if "seller_account" in fields:
        key += f"|acct={fields['seller_account']}"
    if fields.get("stated_rate") is not None:
        key += "|own_rate"  # text names its own rate; the value itself is tracked as stated_rate
    return key


class Refused(RuntimeError):
    """HTTP 403 / 418: Binance refused this IP. Never retried: retrying into a ban extends it."""


THROTTLE_PAUSE_S = 60  # after a 429; the measured lift is < 30 s, and the service pauses as long


def call(session, method, url, retries=4, **request_args):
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
            return body.get("data")
        except Refused:
            raise
        except Exception as error:  # noqa: BLE001 - network errors, 429, 5xx, a bad body
            if attempt == retries - 1:
                raise
            throttled = getattr(getattr(error, "response", None), "status_code", None) == 429
            wait = THROTTLE_PAUSE_S if throttled else 2 ** attempt
            print(f"  retry {attempt + 1} for {url.rsplit('/', 1)[-1]}: {error}; sleep {wait}s", file=sys.stderr)
            time.sleep(wait)


def flat_stats(snap):
    """The numbers worth comparing at a glance; the raw snapshot keeps all ~48 profile fields."""
    user = (snap["profile"] or {}).get("userDetailVo") or {}
    stats = user.get("userStatsRet") or {}
    reviews = snap["review_stats"] or {}
    mins = lambda seconds: round(seconds / 60, 2) if seconds else None  # noqa: E731
    return {
        "fetched_at": snap["fetched_at"],
        "nickName": user.get("nickName"),
        "userIdentity": user.get("userIdentity"),
        "registerDays": stats.get("registerDays"),
        "firstOrderDays": stats.get("firstOrderDays"),
        "orders_all": stats.get("completedOrderNum"),
        "orders_buy_all": stats.get("completedBuyOrderNum"),
        "orders_sell_all": stats.get("completedSellOrderNum"),
        "orders_30d": stats.get("completedOrderNumOfLatest30day"),
        "orders_buy_30d": stats.get("completedBuyOrderNumOfLatest30day"),
        "orders_sell_30d": stats.get("completedSellOrderNumOfLatest30day"),
        "finish_rate_30d": stats.get("finishRateLatest30day"),
        "avg_pay_min_30d": mins(stats.get("avgPayTimeOfLatest30day")),
        "avg_release_min_30d": mins(stats.get("avgReleaseTimeOfLatest30day")),
        "counterparties": stats.get("counterpartyCount"),
        "deposit": user.get("margin"),
        "deposit_unit": user.get("marginUnit"),
        "kyc": user.get("kycStatus"),
        "reviews_total": reviews.get("totalCount"),
        "reviews_positive": reviews.get("positiveCount"),
        "reviews_negative": reviews.get("negativeCount"),
        "negative_rate": reviews.get("negativeRate"),
        "online_ads": len((snap["profile"] or {}).get("buyList") or []) + len((snap["profile"] or {}).get("sellList") or []),
    }


def fetch_stats(session, user_no, trigger_ads, fetched_at):
    snap = {"schema": SCHEMA_VERSION, "userNo": user_no, "fetched_at": iso(fetched_at),
            "trigger_ads": trigger_ads, "profile": None, "review_stats": None, "errors": []}
    for key, fetch in (("profile", lambda: call(session, "GET", PROFILE, params={"userNo": user_no})),
                    ("review_stats", lambda: call(session, "POST", REVIEW_STATS, json={"userNo": user_no}))):
        try:
            snap[key] = fetch()
        except Refused:  # a ban stops the run; per-item handling would keep hammering it
            raise
        except Exception as error:  # noqa: BLE001 - keep the rest of the snapshot
            snap["errors"].append(f"{key}: {error}")
    seller_dir = os.path.join(STATS_DIR, user_no)
    os.makedirs(seller_dir, exist_ok=True)
    save(os.path.join(seller_dir, fetched_at.strftime("%Y%m%dT%H%M%SZ") + ".json"), snap)
    return snap


def record_ads(rows, ads, texts, run_id, run_at):
    """Fold one run's filtered ads into ads.json; return the events to append."""
    events = []
    for row in rows:
        desc = (row.get("description") or "").strip()
        sha = hashlib.sha256(desc.encode()).hexdigest() if desc else None
        if sha:
            texts.setdefault(sha, desc)
        current = {field: row.get(field) for field in TRACKED if field not in ("desc_sha", "type", "stated_rate")}
        current.update(desc_sha=sha, type=ad_type(row), stated_rate=(row.get("filter") or {}).get("stated_rate"))
        adv_no = row["adv_no"]
        old = ads.get(adv_no)
        if old is None:
            ads[adv_no] = old = {
                "adv_no": adv_no, "advertiser_id": row.get("advertiser_id"),
                "side_for_you": row.get("side_for_you"), "asset": row.get("asset"), "fiat": row.get("fiat"),
                "first_seen": iso(run_at), "seen_runs": 0, "versions": [], "nicks": [],
            }
            events.append({"ts": iso(run_at), "run": run_id, "event": "new", "adv_no": adv_no,
                           "advertiser_id": row.get("advertiser_id"), "nick": row.get("advertiser"),
                           "record": {**current, **{field: row.get(field) for field in LATEST_ONLY},
                                      "side_for_you": row.get("side_for_you"), "asset": row.get("asset"),
                                      "fiat": row.get("fiat"), "filter": row.get("filter")}})
        else:
            changes = {field: [old["current"].get(field), value] for field, value in current.items()
                       if old["current"].get(field) != value}
            if changes:
                events.append({"ts": iso(run_at), "run": run_id, "event": "changed", "adv_no": adv_no,
                               "advertiser_id": row.get("advertiser_id"), "changes": changes})
        if row.get("advertiser") and row["advertiser"] not in old["nicks"]:
            old["nicks"].append(row["advertiser"])
        old["current"] = current
        old["latest"] = {field: row.get(field) for field in LATEST_ONLY}
        old["filter"] = row.get("filter")
        old["last_seen"] = iso(run_at)
        old["seen_runs"] += 1
        last_version = old["versions"][-1] if old["versions"] else None
        key = (sha, current["type"], current["bucket"])
        if not last_version or (last_version["desc_sha"], last_version["type"], last_version["bucket"]) != key:
            old["versions"].append({"desc_sha": sha, "type": current["type"], "bucket": current["bucket"],
                                    "first_seen": iso(run_at), "last_seen": iso(run_at)})
        else:
            last_version["last_seen"] = iso(run_at)
    return events


def summarize(ads, advertisers, sellers):
    """Rebuild per-advertiser counts from ads.json (derived data; never edited by hand).

    seller_status / seller_cases are a read-only VIEW of sellers.json, re-read every run.
    sellers.json is the source of truth (written by p2p_filter.py and by hand);
    never write status back from here.
    """
    by_user = {}
    for ad in ads.values():
        by_user.setdefault(ad["advertiser_id"], []).append(ad)
    out = {}
    for user_no, user_ads in by_user.items():
        prev = advertisers.get(user_no, {})
        versions = [version for ad in user_ads for version in ad["versions"]]
        out[user_no] = {
            "nicks": sorted({nick for ad in user_ads for nick in ad["nicks"]}),
            "first_seen": min(ad["first_seen"] for ad in user_ads),
            "last_seen": max(ad["last_seen"] for ad in user_ads),
            "ads_distinct": len(user_ads),
            "ad_versions": len(versions),
            "distinct_texts": len({version["desc_sha"] for version in versions}),
            # every version ever posted, by type: "posted 99 'many transactions' ads"
            "versions_by_type": dict(Counter(version["type"] for version in versions).most_common()),
            "versions_by_bucket": dict(Counter(version["bucket"] for version in versions)),
            # what the advertiser runs right now (latest version of each ad)
            "current_by_type": dict(Counter(ad["current"]["type"] for ad in user_ads).most_common()),
            "ever_passed": any(version["bucket"] == "pass" for version in versions),
            "seller_status": (sellers.get(user_no) or {}).get("status"),
            "seller_cases": len((sellers.get(user_no) or {}).get("cases") or []),
            "bait_ads_seen": sum(any(str(reason).startswith("BAIT:") for reason in ad["current"].get("reasons") or [])
                                 for ad in user_ads),
            "stats_fetched_at": prev.get("stats_fetched_at"),
            "stats": prev.get("stats"),
        }
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("filtered", nargs="+", help="JSON(s) written by p2p_filter.py")
    parser.add_argument("--stats-buckets", default="pass",
                    help="buckets whose advertisers get seller stats (default pass; e.g. pass,review)")
    parser.add_argument("--ttl-hours", type=float, default=STATS_TTL_HOURS, help="re-fetch seller stats after this")
    parser.add_argument("--delay", type=float, default=0.3, help="sleep between stats fetches, s")
    args = parser.parse_args()

    os.makedirs(STATS_DIR, exist_ok=True)
    lock = open(os.path.join(REC, ".lock"), "w")
    try:  # two overlapping runs would each rewrite ads.json from a stale copy
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        sys.exit("another p2p_stats.py run holds records/.lock")

    run_at = now()
    run_id = run_at.strftime("%Y%m%dT%H%M%SZ")
    rows, seen = [], set()
    for path in args.filtered:
        with open(path, encoding="utf-8") as out_file:
            for row in json.load(out_file):
                if row["adv_no"] not in seen:  # same ad in two input files = one sighting
                    seen.add(row["adv_no"])
                    rows.append(row)

    ads, texts = load(ADS, {}), load(TEXTS, {})
    advertisers = load(ADVERTISERS, {})
    events = record_ads(rows, ads, texts, run_id, run_at)
    with open(EVENTS, "a", encoding="utf-8") as out_file:
        for event in events:
            out_file.write(json.dumps(event, ensure_ascii=False) + "\n")
    save(ADS, ads)
    save(TEXTS, texts)
    advertisers = summarize(ads, advertisers, load(SELLERS, {}))

    wanted = set(args.stats_buckets.split(","))
    triggers = {}
    for row in rows:
        if row.get("bucket") in wanted:
            triggers.setdefault(row["advertiser_id"], []).append(
                {"adv_no": row["adv_no"], "bucket": row["bucket"], "price": row.get("price")})
    session = requests.Session()
    fetched = skipped = 0
    for user_no, trigger_ads in triggers.items():
        last = advertisers[user_no].get("stats_fetched_at")
        if last and now() - datetime.fromisoformat(last) < timedelta(hours=args.ttl_hours):
            skipped += 1
            continue
        snap = fetch_stats(session, user_no, trigger_ads, now())
        advertisers[user_no]["stats_fetched_at"] = snap["fetched_at"]
        advertisers[user_no]["stats"] = flat_stats(snap) if not snap["errors"] else {
            **(advertisers[user_no].get("stats") or {}), "last_errors": snap["errors"]}
        fetched += 1
        stats = advertisers[user_no]["stats"]
        print(f"  stats {stats.get('nickName')}: {stats.get('orders_all')} orders, "
              f"{stats.get('reviews_negative')}/{stats.get('reviews_total')} negative", file=sys.stderr)
        time.sleep(args.delay)
    save(ADVERTISERS, advertisers)

    new = sum(event["event"] == "new" for event in events)
    print(f"run {run_id}: {len(rows)} ads seen, {new} new, {len(events) - new} changed; "
          f"{len(advertisers)} advertisers on record; seller stats: {fetched} fetched, "
          f"{skipped} fresh (<{args.ttl_hours:g}h)", file=sys.stderr)


if __name__ == "__main__":
    main()
