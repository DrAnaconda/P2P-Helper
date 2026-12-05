"""The poller: scans the market, fetches texts, runs the model, and tells the UI what changed.

Threads (all stop when disarmed except housekeeping; every Binance call shares one rate limiter):
  scanner   search pages 1..N -> listing fields (price, limits, ...); ads missing from a FULL
            scan are marked gone.
  enricher  one profile call per seller -> description of every ad + the seller's stats.
            Re-fetched every `profile_refresh_min`; a new ad of a known seller re-fetches at once.
  promoted  every `promoted_poll_s`, each promoted seller's profile DIRECTLY (not via the queue);
            their ads are also first in the model queue and first in the feed.
  llm       one text at a time (ollama with NUM_PARALLEL=1: parallel calls only queue).
            Order: promoted sellers first, then best price. Cached by text, so a template shared
            by 20 ads costs one extraction.
  house     mute / promote expiry; sweeps the feed for integrations every 5 s.
  sender    integrations: posts each new pass/review card to every enabled target (integrations.py).

Visibility (what the feed shows) = alive, seller and text cluster not muted, inside the filter set
(promoted sellers have their own), not skipped for this text. Muted sellers cost no model calls either. The rules themselves are
p2p_filter.apply_rules; nothing here decides a bucket on its own.
"""
import heapq
import itertools
import json
import os
import threading
import time
import traceback

import p2p_filter

from . import binance
from .clusters import Clusters
from .integrations import Integrations

GROUPS = ("pass", "review", "business", "reject", "pending")
# What the model read, filterable by value.
FIELD_FILTERS = {field: p2p_filter.EXTRACT_SCHEMA["properties"][field]["enum"]
                 for field in ("payments", "third_party_payers", "destination", "receipts", "seller_account", "fee")}


def default_filter():
    """One filter set. 0 / empty = off. Ads outside it are still read, just after those inside."""
    return {"groups": ["pass", "review", "business"],  # + "reject", "pending" (waiting for text / model)
            "amount_min": 0, "amount_max": 0,          # my order size, in fiat: ad's [min, max] must overlap it
            "price_min": 0.0, "price_max": 0.0,
            "pay_methods": [],                         # any of these (Binance's method names)
            "fields": {key: [] for key in FIELD_FILTERS}}  # allowed values per field; ads not read yet pass


def clean_filter(old, patch):
    filter_set = json.loads(json.dumps(old))
    for key, value in (patch or {}).items():
        if key == "groups":
            filter_set[key] = [group for group in GROUPS if group in value]
        elif key == "pay_methods":
            filter_set[key] = sorted({str(item) for item in value or []})
        elif key == "fields":
            for field, vals in (value or {}).items():
                if field in FIELD_FILTERS:
                    filter_set["fields"][field] = [item for item in FIELD_FILTERS[field] if item in (vals or [])]
        elif key in ("amount_min", "amount_max"):
            filter_set[key] = max(0, int(float(value or 0)))
        elif key in ("price_min", "price_max"):
            filter_set[key] = max(0.0, float(value or 0))
    return filter_set


DEFAULTS = {
    "armed": False,
    # "normal" for everyone, "promoted" for promoted sellers: a promoted seller is a baseline you
    # watch, so e.g. no price/limit filter there, while a degraded ad of theirs can still be
    # filtered out without demoting or muting them.
    "filters": {"normal": default_filter(), "promoted": default_filter()},
    "binance_rps": 2.0,        # target for ALL Binance calls together; capped at binance.MAX_RPS
    "scan_pause_s": 20,        # pause between full market scans; 0 = back to back
    "max_pages": 0,            # 0 = every page (20 ads a page: ~56 pages for ~1,100 ads)
    "promoted_poll_s": 10,
    "profile_refresh_min": 30,
}
LISTING_KEYS = ("asset", "fiat", "price", "available", "min_fiat", "max_fiat", "pay_methods", "pay_time_limit_min",
                "is_safe_payment", "taker_additional_kyc", "advertiser", "advertiser_id", "user_type", "user_grade",
                "month_orders", "month_finish_rate", "positive_rate", "url")
TEXT_KEYS = ("description", "auto_reply", "buyer_reg_days_min", "buyer_kyc_required", "tags", "created", "updated")


def _f(item):
    try:
        return float(item)
    except (TypeError, ValueError):
        return None


class Engine:
    def __init__(self, store, client=None, emit=None, sellers_path=None, extract=None, data_dir=None,
                 integrations_seed=None, http=None):
        self.store = store
        self.client = client or binance.Client()
        self.emit = emit or (lambda msg: None)
        self.on_ban = lambda: None  # app.py points it at the buy side: a 418 stops every caller of the IP
        self.extract = extract or p2p_filter.extract  # tests pass a fake
        self.settings = store.get_settings(DEFAULTS)
        old = {row["key"]: json.loads(row["value"]) for row in store.query("SELECT key, value FROM settings")}
        if "filters" not in old and "groups" in old:  # first version kept one flat filter set
            self.settings["filters"]["normal"] = clean_filter(self.settings["filters"]["normal"], old)
            store.put_setting("filters", self.settings["filters"])
        for scope in ("normal", "promoted"):  # fill keys added since the set was stored
            self.settings["filters"][scope] = clean_filter(default_filter(), self.settings["filters"].get(scope))
        self.clusters = Clusters(store)
        self.client.rps = self.settings["binance_rps"]
        self.stop = threading.Event()
        self.wake_scan = threading.Event()
        self.wake_promoted = threading.Event()
        self.cv = threading.Condition()
        self.enrich_q, self.enrich_set = [], set()
        self.llm_q, self.llm_set = [], set()
        self.seq = itertools.count()
        self._import_sellers(sellers_path)
        self.integ = Integrations(store, self, data_dir=data_dir, seed_path=integrations_seed, http=http)
        self.stat = {"scans": 0, "scan_page": None, "scan_pages": None, "last_scan_s": None, "last_scan_at": None,
                     "llm_busy": None, "llm_done": 0, "llm_secs": [], "errors": [], "banned": False}

    # ---------------------------------------------------------------- lifecycle
    def start(self):
        for name in ("scanner", "enricher", "promoted", "llm", "house", "sender"):
            threading.Thread(target=self._guard, args=(name,), name=name, daemon=True).start()
        self._rekey()
        self._requeue_pending()

    def _rekey(self):
        """After a model, prompt or model-input change (v10 added the auto-reply and the demand
        check) stored ads still carry the old text_key and the old bucket. Re-key them at start, so
        they are re-read on arming instead of when their text next goes stale."""
        count = 0
        for row in self.store.query("SELECT adv_no, data, text_key FROM ads WHERE gone_at IS NULL AND text_key IS NOT NULL"):
            data = json.loads(row["data"])
            model_input = p2p_filter.model_text(data.get("description"), data.get("auto_reply"))
            key = p2p_filter.text_key(model_input) if model_input else ""
            if key != row["text_key"]:
                self.store.execute("UPDATE ads SET text_key=? WHERE adv_no=?", (key, row["adv_no"]))
                self.classify(row["adv_no"])
                count += 1
        if count:
            print(f"re-keyed {count} ads for {p2p_filter.MODEL} {p2p_filter.PROMPT_VERSION}", flush=True)

    def _guard(self, name):
        loop = getattr(self, "_" + name)
        while not self.stop.is_set():
            try:
                loop()
            except binance.Banned as error:
                self.error(f"{name}: {error}. Disarmed; wait before arming again.")
                self.stat["banned"] = True
                self.set_settings({"armed": False})
                self.on_ban()
            except binance.Throttled as error:
                self.error(f"{name}: {error}")
            except Exception as error:  # noqa: BLE001 - a thread must never die silently
                self.error(f"{name}: {type(error).__name__}: {error}")
                traceback.print_exc()
                self.stop.wait(5)

    def armed(self):
        return self.settings["armed"] and not self.stop.is_set()

    def error(self, msg):
        self.stat["errors"] = (self.stat["errors"] + [{"at": time.time(), "msg": msg}])[-8:]
        print("ERROR", msg, flush=True)

    def set_settings(self, new):
        changed = {}
        for key, value in new.items():
            if key not in DEFAULTS:
                continue
            if key == "filters":
                value = {scope: clean_filter(self.settings["filters"][scope], (value or {}).get(scope)) for scope in ("normal", "promoted")}
            elif key == "armed":
                value = bool(value)
            else:
                value = type(DEFAULTS[key])(value)
                if key == "binance_rps":
                    value = min(max(value, 0.05), binance.MAX_RPS)
                elif value < 0:
                    value = 0
            if self.settings.get(key) != value:
                self.settings[key] = value
                self.store.put_setting(key, value)
                changed[key] = value
        if "binance_rps" in changed:
            self.client.rps = changed["binance_rps"]
        if changed.get("armed"):
            self.stat["banned"] = False
            self.wake_scan.set()
            self.wake_promoted.set()
            with self.cv:
                self.cv.notify_all()
        if "filters" in changed:
            self.emit({"type": "reset"})
            self._reprioritize()
        if changed:
            self.store.log("settings", "", json.dumps(changed))
            self.emit({"type": "settings", "settings": self.settings})
        return changed

    # ---------------------------------------------------------------- seller marks (bait flags, hand blocks)
    def _import_sellers(self, path):
        """Marks live in SQLite. A sellers.json is imported once and then no longer read: editing it
        does nothing; Block / Unblock on the page is the way."""
        if self.store.query("SELECT 1 FROM settings WHERE key='sellers_json_imported'"):
            return
        count = self.store.import_sellers_json(p2p_filter.load_json(path, {}) if path and os.path.exists(path) else {})
        self.store.put_setting("sellers_json_imported", {"path": path, "cases": count, "at": time.time()})

    def blocked_reason(self, mark):
        # CONTRACT kept from p2p_filter.blocked_reason: p2p_stats keys blocked ads off the "blocked seller" prefix
        if not mark or mark["status"] != "blocked":
            return None
        if mark["reason"]:
            return f"blocked seller ({time.strftime('%Y-%m-%d', time.localtime(mark['at'] or 0))}: {mark['reason']})"
        first = (mark["cases"] or [{}])[0]
        return f"blocked seller ({first.get('date', '?')}: {first.get('reason', 'no reason recorded')})"

    @staticmethod
    def flag_text(mark):
        """Same wording as p2p_filter.seller_flag. A flag never changes the bucket."""
        if not mark or not mark["cases"]:
            return None
        first = mark["cases"][0]
        return f"HEAVY FLAG: {len(mark['cases'])} case(s), first {first['date']}: {first['reason']}"

    # ---------------------------------------------------------------- ads
    def ad(self, adv_no):
        row = self.store.query("SELECT * FROM ads WHERE adv_no=?", (adv_no,))
        return dict(row[0]) if row else None

    def is_promoted(self, sid, now=None):
        seller = self.store.seller(sid) if sid else None
        return bool(seller and seller["promote_until"] and seller["promote_until"] > (now or time.time()))

    def is_muted(self, sid, now=None):
        seller = self.store.seller(sid) if sid else None
        return bool(seller and seller["mute_until"] and seller["mute_until"] > (now or time.time()))

    def upsert(self, adv, user, text_src=None, create=True):
        """Merge one ad from a search row or a profile list. -> adv_no, or None if unknown and
        create=False (a non-promoted seller's profile may list ads search never showed us)."""
        now = time.time()
        flat = binance.flatten(adv, user, text_src)
        adv_no, sid = flat["adv_no"], flat["advertiser_id"]
        row = self.ad(adv_no)
        if row is None and not create:
            return None
        old = json.loads(row["data"]) if row else {}
        data = dict(old)
        for key in LISTING_KEYS:
            if flat.get(key) is not None or key not in data:
                data[key] = flat.get(key)
        price = _f(data.get("price"))
        text_key = row["text_key"] if row else None
        text_at = row["text_at"] if row else None
        text_changed = False
        cluster_id = row["cluster_id"] if row else None
        if text_src is not None:
            for key in TEXT_KEYS:
                data[key] = flat.get(key)
            model_input = p2p_filter.model_text(data["description"], data.get("auto_reply"))
            new_key = p2p_filter.text_key(model_input) if model_input else ""
            cluster_id = self.clusters.record(sid, data["description"] or data.get("auto_reply"))
            text_changed = new_key != text_key
            text_key, text_at = new_key, now
        if sid:
            self.store.touch_seller(sid, data.get("advertiser"))
        if row is None:
            self.store.execute("INSERT INTO ads(adv_no, seller_id, price, data, text_key, text_at, bucket, reasons, first_seen, "
                      "last_seen) VALUES(?,?,?,?,?,?,?,?,?,?)",
                      (adv_no, sid, price, json.dumps(data, ensure_ascii=False), text_key, text_at, "pending",
                       json.dumps(["description not fetched yet"]), now, now))
        else:
            prev = row["prev_price"]
            if row["price"] is not None and price is not None and abs(row["price"] - price) > 1e-9:
                prev = row["price"]
            self.store.execute("UPDATE ads SET seller_id=?, price=?, prev_price=?, data=?, text_key=?, text_at=?, last_seen=?, "
                      "gone_at=NULL WHERE adv_no=?",
                      (sid, price, prev, json.dumps(data, ensure_ascii=False), text_key, text_at, now, adv_no))
        if cluster_id is not None:
            self.store.execute("UPDATE ads SET cluster_id=? WHERE adv_no=?", (cluster_id, adv_no))
        if text_key is None or (text_at is not None and now - text_at > self.settings["profile_refresh_min"] * 60):
            if self.listing_ok(sid, data):
                self.want_profile(sid, price, self._tier(sid, data))
        listing_changed = row is None or row["gone_at"] is not None or any(old.get(key) != data.get(key) for key in LISTING_KEYS)
        if text_key is not None and (text_changed or listing_changed):
            self.classify(adv_no)
        elif listing_changed:
            self.push(adv_no)
        return adv_no

    def classify(self, adv_no):
        """Bucket from the cached extraction, or queue the text for the model."""
        ad = self.ad(adv_no)
        if not ad or ad["text_key"] is None:
            return
        data = json.loads(ad["data"])
        blocked = self.blocked_reason(self.store.mark(ad["seller_id"]))
        if blocked:
            self._set_bucket(adv_no, "reject", [blocked])
        elif ad["text_key"] == "":
            self._set_bucket(adv_no, "review", ["no description, no auto-reply"])
        else:
            fields = self.store.extraction(ad["text_key"])
            if fields is None:
                ok = self.listing_ok(ad["seller_id"], data)
                self._set_bucket(adv_no, "pending", ["waiting for the model" if ok else
                                                     "outside your price / order size / payment filters: not read"],
                                 push=False)
                if ok:
                    self.want_llm(adv_no)
            else:
                bucket, reasons = p2p_filter.apply_rules(fields, data.get("price"),
                                                 p2p_filter.model_text(data.get("description"), data.get("auto_reply")))
                bait = [row for row in reasons if row.startswith(p2p_filter.BAIT_PREFIX)]
                for row in bait:
                    self.store.add_case(ad["seller_id"], adv_no, data.get("price"), row, fields.get("stated_rate_evidence", ""))
                self._set_bucket(adv_no, bucket, reasons)
                return
        self.push(adv_no)

    def _set_bucket(self, adv_no, bucket, reasons, push=True):
        self.store.execute("UPDATE ads SET bucket=?, reasons=? WHERE adv_no=?", (bucket, json.dumps(reasons, ensure_ascii=False),
                                                                        adv_no))
        if push:
            self.push(adv_no)

    def mark_gone(self, adv_nos):
        now = time.time()
        for ad in adv_nos:
            self.store.execute("UPDATE ads SET gone_at=? WHERE adv_no=? AND gone_at IS NULL", (now, ad))
            self.emit({"type": "remove", "adv_no": ad})

    # ---------------------------------------------------------------- what the UI sees
    def cluster_muted(self, cid, now=None):
        if cid is None:
            return False
        row = self.store.query("SELECT until FROM cluster_mutes WHERE cluster_id=?", (cid,))
        return bool(row and row[0]["until"] > (now or time.time()))

    def ad_muted(self, ad, now=None):
        return self.is_muted(ad["seller_id"], now) or self.cluster_muted(ad.get("cluster_id"), now)

    def visible(self, ad, now=None):
        now = now or time.time()
        if ad["gone_at"] is not None or self.ad_muted(ad, now):
            return False
        filter_set = self.settings["filters"]["promoted" if self.is_promoted(ad["seller_id"], now) else "normal"]
        if self.grade(ad, filter_set)["group"] not in filter_set["groups"]:
            return False
        if not self.in_filters(json.loads(ad["data"]), filter_set):
            return False
        if self.store.query("SELECT 1 FROM skips WHERE adv_no=? AND text_key=?", (ad["adv_no"], ad["text_key"] or "")):
            return False
        return True

    def grade(self, ad, filter_set=None, fields=None):
        """The group the user sees, from the rules' bucket and the ticked model-read values.
        Filters grade, they never hide:
          rules pass   + every ticked value matches -> pass
          rules pass   + some value misses           -> review (shown, not hidden), misses listed
          rules review                               -> review, still scored
          reject / business / pending                -> unchanged, not scored
        -> {group, score, total, misses}; score None when not scored. `misses` = [(field, value, allowed)]."""
        rules = ad["bucket"]
        if filter_set is None:
            filter_set = self.settings["filters"]["promoted" if self.is_promoted(ad["seller_id"]) else "normal"]
        picked = {field: value for field, value in filter_set["fields"].items() if value}
        if rules not in ("pass", "review"):
            return {"group": rules, "score": None, "total": len(picked), "misses": []}
        if fields is None and ad["text_key"]:
            fields = self.store.extraction(ad["text_key"])
        misses = [(field, (fields or {}).get(field), allowed) for field, allowed in picked.items() if (fields or {}).get(field) not in allowed] \
            if fields else []  # text-less ads ("no description") have no reading: review, unscored
        return {"group": "pass" if rules == "pass" and not misses else "review",
                "score": len(picked) - len(misses) if fields and picked else None, "total": len(picked), "misses": misses}

    def in_filters(self, data, filter_set):
        return self.filter_reason(data, filter_set) is None

    def filter_reason(self, data, filter_set):
        """-> None if the ad passes the LISTING filters of `filter_set` (price, order size, payment
        methods), else what hides it (shown in the UI). Model-read values never hide an ad: they
        decide pass vs review in grade()."""
        price = _f(data.get("price"))
        if (filter_set["price_min"] and (price is None or price < filter_set["price_min"])) or (filter_set["price_max"] and (price is None or price > filter_set["price_max"])):
            return "price"
        low, high = _f(data.get("min_fiat")), _f(data.get("max_fiat"))
        if filter_set["amount_max"] and low is not None and low > filter_set["amount_max"]:
            return "order size"  # their minimum order is above my biggest
        if filter_set["amount_min"] and high is not None and high < filter_set["amount_min"]:
            return "order size"  # their maximum is below my smallest
        if filter_set["pay_methods"] and not set(data.get("pay_methods") or []) & set(filter_set["pay_methods"]):
            return "payment methods"
        return None

    def breakdown(self):
        """Per group: ads alive / ads that pass everything else (= shown when the group is ticked);
        and for the ticked groups, what hides the rest. Cached 3 s: the status goes out every second."""
        now = time.time()
        if getattr(self, "_breakdown_cache", None) and now - self._breakdown_cache[0] < 3:
            return self._breakdown_cache[1]
        promo = {row["seller_id"] for row in self.store.query("SELECT seller_id FROM sellers WHERE promote_until > ?", (now,))}
        muted = {row["seller_id"] for row in self.store.query("SELECT seller_id FROM sellers WHERE mute_until > ?", (now,))}
        mclu = {row["cluster_id"] for row in self.store.query("SELECT cluster_id FROM cluster_mutes WHERE until > ?", (now,))}
        skips = {(row["adv_no"], row["text_key"]) for row in self.store.query("SELECT adv_no, text_key FROM skips")}
        groups = {group: {"total": 0, "shown": 0} for group in GROUPS}
        hidden = {}
        for row in self.store.query("SELECT * FROM ads WHERE gone_at IS NULL"):
            filter_set = self.settings["filters"]["promoted" if row["seller_id"] in promo else "normal"]
            group = self.grade(row, filter_set)["group"]
            group = group if group in groups else "pending"
            groups[group]["total"] += 1
            if row["seller_id"] in muted:
                why = "muted seller"
            elif row["cluster_id"] in mclu:
                why = "muted team"
            elif (row["adv_no"], row["text_key"] or "") in skips:
                why = "skipped"
            else:
                why = self.filter_reason(json.loads(row["data"]), filter_set)
            if why is None:
                groups[group]["shown"] += 1
            elif group in filter_set["groups"]:
                hidden[why] = hidden.get(why, 0) + 1
        out = {"groups": groups, "hidden": dict(sorted(hidden.items(), key=lambda item: -item[1]))}
        self._breakdown_cache = (now, out)
        return out

    def listing_ok(self, sid, data):
        """Filters that need only the search listing (price, order size, payment methods), checked
        BEFORE any profile call or model read: an ad outside them costs nothing.
        Promoted sellers are judged by their own filter set."""
        filter_set = self.settings["filters"]["promoted" if self.is_promoted(sid) else "normal"]
        return self.filter_reason(data, filter_set) is None

    def _tier(self, sid, data):
        """Queue order: promoted sellers first, then best price (the second key)."""
        return 0 if self.is_promoted(sid) else 1

    def notes(self, sid):
        return [dict(row) for row in self.store.query("SELECT * FROM notes WHERE seller_id=? AND cluster_id IS NULL ORDER BY at",
                                           (sid,))] if sid else []

    def cluster_notes(self, cid):
        return [dict(row) for row in self.store.query("SELECT * FROM notes WHERE cluster_id=? ORDER BY at", (cid,))] \
            if cid is not None else []

    def contradicted(self):
        """-> (seller ids, cluster ids) with a contradiction note: they sink in the feed, nothing else.
        Notes never reach the model or the rules; muting is the hard tool."""
        rows = self.store.query("SELECT DISTINCT seller_id, cluster_id FROM notes WHERE kind='contradiction'")
        return ({row["seller_id"] for row in rows if row["seller_id"]},
                {row["cluster_id"] for row in rows if row["cluster_id"] is not None})

    def card(self, ad):
        seller = self.store.seller(ad["seller_id"]) or {}
        data = json.loads(ad["data"])
        fields = self.store.extraction(ad["text_key"]) if ad["text_key"] else None
        now = time.time()
        mark = self.store.mark(ad["seller_id"])
        flag, cases = self.flag_text(mark), (mark or {}).get("cases") or []
        promoted = bool(seller.get("promote_until") and seller["promote_until"] > now)
        notes = self.notes(ad["seller_id"])
        cnotes = self.cluster_notes(ad.get("cluster_id"))
        contra = any(note["kind"] == "contradiction" for note in notes + cnotes)
        grade = self.grade(ad, self.settings["filters"]["promoted" if promoted else "normal"], fields)
        cluster = self.clusters.info(ad["seller_id"], data.get("description") or data.get("auto_reply"))
        if cluster:
            row = self.store.query("SELECT until FROM cluster_mutes WHERE cluster_id=?", (cluster["id"],))
            cluster["notes"] = cnotes
            cluster["mute_until"] = row[0]["until"] if row and row[0]["until"] > now else None
        return {
            "adv_no": ad["adv_no"], "ad": data, "bucket": grade["group"], "rules_bucket": ad["bucket"],
            "reasons": json.loads(ad["reasons"] or "[]"),
            "score": grade["score"], "score_total": grade["total"],
            "misses": [{"field": field, "value": value, "allowed": allowed} for field, value, allowed in grade["misses"]],
            "fields": fields, "price": ad["price"], "prev_price": ad["prev_price"],
            "first_seen": ad["first_seen"], "last_seen": ad["last_seen"], "text_at": ad["text_at"],
            "seller": {"id": ad["seller_id"], "nick": seller.get("nick"), "stats": json.loads(seller["stats"]) if seller.get("stats") else None,
                       "profile_at": seller.get("profile_at"), "promote_until": seller.get("promote_until") if promoted else None,
                       "mute_until": seller.get("mute_until"), "flag": flag, "cases": cases, "notes": notes,
                       "mark": (mark or {}).get("status"),
                       "contradiction": contra},
            "cluster": cluster,
            "promoted": promoted,
            "key": [0 if promoted else 2 if contra else 1, -(ad["price"] or 0), -(ad["first_seen"] or 0), ad["adv_no"]],
        }

    def push(self, adv_no):
        ad = self.ad(adv_no)
        if ad and self.visible(ad):
            card = self.card(ad)
            self.emit({"type": "card", "card": card})
            self.integ.offer(dict(ad, bucket=card["bucket"]))  # the graded group; once per (integration, ad, text, group)
        else:
            self.emit({"type": "remove", "adv_no": adv_no})

    def feed(self, after=None, limit=30):
        """Visible cards in feed order, the page after `after` (a card's key). Keyset, not offset,
        so cards arriving or leaving between two scroll loads neither repeat nor go missing."""
        now = time.time()
        rows = self.store.query("SELECT * FROM ads WHERE gone_at IS NULL")
        promo = {row["seller_id"] for row in self.store.query("SELECT seller_id FROM sellers WHERE promote_until > ?", (now,))}
        c_sel, c_clu = self.contradicted()
        keyed = sorted(((0 if row["seller_id"] in promo else 2 if row["seller_id"] in c_sel or row["cluster_id"] in c_clu else 1, -(row["price"] or 0), -(row["first_seen"] or 0), row["adv_no"]),
                        dict(row)) for row in rows)
        out = []
        for key, row in keyed:
            if after is not None and list(key) <= list(after):
                continue
            if self.visible(row, now):
                out.append(self.card(row))
                if len(out) >= limit:
                    break
        return out

    def pay_methods(self):
        """Every method on an alive ad, with how many ads take it (for the filter checkboxes)."""
        ads_per_method = {}
        for row in self.store.query("SELECT data FROM ads WHERE gone_at IS NULL"):
            for method in json.loads(row["data"]).get("pay_methods") or []:
                ads_per_method[method] = ads_per_method.get(method, 0) + 1
        return sorted(({"name": method_name, "ads": ad_count} for method_name, ad_count in ads_per_method.items()), key=lambda item: -item["ads"])

    def counts(self):
        alive = {row["bucket"]: row["n"] for row in self.store.query("SELECT bucket, COUNT(*) n FROM ads WHERE gone_at IS NULL GROUP BY bucket")}
        return {group: alive.get(group, 0) for group in GROUPS}

    def status(self):
        secs = self.stat["llm_secs"]
        return {
            "armed": self.settings["armed"], "banned": self.stat["banned"],
            "scans": self.stat["scans"], "scan_page": self.stat["scan_page"], "scan_pages": self.stat["scan_pages"],
            "last_scan_s": self.stat["last_scan_s"], "last_scan_at": self.stat["last_scan_at"],
            "counts": self.counts(), "breakdown": self.breakdown(), "scan_cut_at": self.stat.get("scan_cut_at"), "llm_queue": len(self.llm_set), "llm_busy": self.stat["llm_busy"],
            "llm_done": self.stat["llm_done"], "llm_avg_s": sum(secs) / len(secs) if secs else None,
            "profile_queue": len(self.enrich_set), "requests": self.client.n_requests, "throttled": self.client.n_429,
            "rps_measured": round(self.client.measured_rps(), 2), "rps_effective": self.client.effective_rps(),
            "cooldown_s": max(0, round(self.client.cooldown_until - time.time())),
            "errors": self.stat["errors"], "model": p2p_filter.MODEL, "prompt": p2p_filter.PROMPT_VERSION,
        }

    def sellers_lists(self):
        now = time.time()
        rows = self.store.query("SELECT seller_id, nick, mute_until, promote_until FROM sellers "
                         "WHERE mute_until > ? OR promote_until > ? ORDER BY nick", (now, now))
        clusters = []
        for row in self.store.query("SELECT cluster_id, until FROM cluster_mutes WHERE until > ? ORDER BY until", (now,)):
            nicks = [item["nick"] for item in self.store.query(
                "SELECT DISTINCT s.nick FROM seller_texts st JOIN texts t ON t.sha = st.sha "
                "LEFT JOIN sellers s ON s.seller_id = st.seller_id WHERE t.cluster_id=? ORDER BY s.nick", (row["cluster_id"],))]
            lead = self.store.query("SELECT t.text FROM clusters c JOIN texts t ON t.sha = c.leader_sha WHERE c.cluster_id=?",
                             (row["cluster_id"],))
            clusters.append({"cluster_id": row["cluster_id"], "until": row["until"], "nicks": nicks,
                             "sample": (lead[0]["text"] if lead else "")[:140]})
        blocked = [dict(row) for row in self.store.query("SELECT seller_id, nick, mark_reason, mark_at FROM sellers "
                                              "WHERE mark='blocked' ORDER BY nick")]
        return {"blocked": blocked,
                "promoted": [dict(row) for row in rows if row["promote_until"] and row["promote_until"] > now],
                "muted": [dict(row) for row in rows if row["mute_until"] and row["mute_until"] > now],
                "muted_clusters": clusters}

    # ---------------------------------------------------------------- history (sellers you worked on)
    def history(self):
        """Every seller and team the user touched: notes, mutes, promotions, skips, blocks, plus
        sellers flagged by a bait case. Newest activity first. Reads the actions log, so only what was
        logged with a seller_id / cluster_id shows (older rows were backfilled in Store)."""
        now = time.time()
        events_by_owner = {}
        for row in self.store.query("SELECT at, action, target, detail, seller_id, cluster_id FROM actions "
                           "WHERE seller_id IS NOT NULL OR cluster_id IS NOT NULL ORDER BY at DESC"):
            key = ("s", row["seller_id"]) if row["seller_id"] else ("c", row["cluster_id"])
            events_by_owner.setdefault(key, []).append({"at": row["at"], "action": row["action"], "target": row["target"],
                                           "detail": row["detail"]})
        sids = {owner[1] for owner in events_by_owner if owner[0] == "s"}
        sids |= {row["seller_id"] for row in self.store.query("SELECT DISTINCT seller_id FROM notes WHERE seller_id IS NOT NULL")}
        sids |= {row["seller_id"] for row in self.store.query("SELECT seller_id FROM sellers WHERE mark IS NOT NULL "
                                                   "OR mute_until IS NOT NULL OR promote_until IS NOT NULL")}
        cids = {owner[1] for owner in events_by_owner if owner[0] == "c"}
        cids |= {row["cluster_id"] for row in self.store.query("SELECT DISTINCT cluster_id FROM notes WHERE cluster_id IS NOT NULL")}
        cids |= {row["cluster_id"] for row in self.store.query("SELECT cluster_id FROM cluster_mutes")}
        out = []
        for sid in sids:
            seller = self.store.seller(sid) or {"seller_id": sid}
            mark = self.store.mark(sid)
            notes = self.notes(sid)
            ads = [(row["price"], json.loads(row["data"])) for row in self.store.query(
                "SELECT price, data FROM ads WHERE seller_id=? AND gone_at IS NULL ORDER BY price DESC", (sid,))]
            events = events_by_owner.get(("s", sid), [])
            last = max([event["at"] for event in events] + [note["at"] for note in notes] + [(mark or {}).get("at") or 0]
                       + [case["at"] or 0 for case in (mark or {}).get("cases") or []])
            out.append({
                "type": "seller", "seller_id": sid, "nick": seller.get("nick") or (ads[0][1].get("advertiser") if ads else None),
                "mark": (mark or {}).get("status"), "mark_reason": (mark or {}).get("reason"), "cases": (mark or {}).get("cases") or [],
                "mute_until": seller.get("mute_until") if (seller.get("mute_until") or 0) > now else None,
                "promote_until": seller.get("promote_until") if (seller.get("promote_until") or 0) > now else None,
                "notes": notes, "events": events[:40], "last_at": last,
                "live_ads": len(ads), "best_price": ads[0][0] if ads else None, "url": ads[0][1].get("url") if ads else None,
            })
        for cid in cids:
            row = self.store.query("SELECT until FROM cluster_mutes WHERE cluster_id=?", (cid,))
            lead = self.store.query("SELECT t.text FROM clusters c JOIN texts t ON t.sha = c.leader_sha WHERE c.cluster_id=?", (cid,))
            nicks = [item["nick"] for item in self.store.query(
                "SELECT DISTINCT s.nick FROM seller_texts st JOIN texts t ON t.sha = st.sha "
                "LEFT JOIN sellers s ON s.seller_id = st.seller_id WHERE t.cluster_id=? ORDER BY s.nick", (cid,)) if item["nick"]]
            notes = self.cluster_notes(cid)
            events = events_by_owner.get(("c", cid), [])
            out.append({
                "type": "team", "cluster_id": cid, "nicks": nicks, "sample": (lead[0]["text"] if lead else "")[:300],
                "mute_until": row[0]["until"] if row and row[0]["until"] > now else None,
                "notes": notes, "events": events[:40],
                "last_at": max([event["at"] for event in events] + [note["at"] for note in notes] + [0]),
            })
        out.sort(key=lambda item: -(item["last_at"] or 0))
        return out

    # ---------------------------------------------------------------- user actions
    def action(self, kind, adv_no=None, seller_id=None, secs=None, cluster_id=None, reason=None):
        ad = self.ad(adv_no) if adv_no else None
        sid = seller_id or (ad and ad["seller_id"])
        now = time.time()
        cid = None
        if kind in ("block", "unblock"):
            if not sid:
                raise ValueError("need a seller")
            self.store.touch_seller(sid, (ad and json.loads(ad["data"]).get("advertiser")) or None)
            if kind == "block":
                self.store.set_mark(sid, "blocked", (reason or "").strip() or None)
            else:  # back to a plain flag when bait cases are on record, else no mark at all
                mark = self.store.mark(sid)
                self.store.set_mark(sid, "flagged" if mark and mark["cases"] else None)
            for row in self.store.query("SELECT adv_no FROM ads WHERE seller_id=? AND gone_at IS NULL", (sid,)):
                self.classify(row["adv_no"])  # reject now, or back through the rules / the model queue
            secs = reason
        elif kind == "skip":
            if not ad:
                raise ValueError("unknown ad")
            self.store.execute("INSERT OR IGNORE INTO skips VALUES(?, ?, ?)", (adv_no, ad["text_key"] or "", now))
            self.emit({"type": "remove", "adv_no": adv_no})
        elif kind in ("mute", "promote"):
            if not sid or not secs or secs <= 0:
                raise ValueError("need a seller and a duration")
            self.store.touch_seller(sid, (ad and json.loads(ad["data"]).get("advertiser")) or None)
            self.store.set_seller_time(sid, kind + "_until", now + secs)
            if kind == "promote":
                self.wake_promoted.set()
            self._push_seller(sid)
        elif kind in ("mute_cluster", "unmute_cluster"):
            cid = cluster_id if cluster_id is not None else (ad and ad["cluster_id"])
            if cid is None:
                raise ValueError("this ad has no text cluster yet")
            if kind == "mute_cluster":
                if not secs or secs <= 0:
                    raise ValueError("need a duration")
                self.store.execute("INSERT INTO cluster_mutes(cluster_id, until) VALUES(?, ?) "
                          "ON CONFLICT(cluster_id) DO UPDATE SET until=excluded.until", (cid, now + secs))
                self._push_cluster(cid)
            else:
                self.store.execute("DELETE FROM cluster_mutes WHERE cluster_id=?", (cid,))
                self._requeue_cluster(cid)
        elif kind in ("unmute", "demote"):
            if not sid:
                raise ValueError("need a seller")
            self.store.set_seller_time(sid, "mute_until" if kind == "unmute" else "promote_until", None)
            if kind == "unmute":
                self._requeue_seller(sid)
            self._push_seller(sid)
        else:
            raise ValueError(f"unknown action {kind}")
        self.store.log(kind, adv_no or sid or f"cluster {cid}", str(secs or ""),
                    seller_id=None if kind.endswith("_cluster") else sid, cluster_id=cid)
        self.emit({"type": "sellers", "sellers": self.sellers_lists()})
        self.emit({"type": "history"})

    def add_note(self, adv_no=None, target="seller", kind="note", text="", seller_id=None, cluster_id=None):
        """A note on a seller or on a text cluster. Shown on the cards; a contradiction also sinks
        them in the feed. Never changes what the model reads or a bucket."""
        ad = self.ad(adv_no) if adv_no else None
        if kind not in ("note", "contradiction"):
            raise ValueError("kind is note or contradiction")
        if not (text or "").strip():
            raise ValueError("empty note")
        if target == "cluster":
            cluster_id = cluster_id if cluster_id is not None else (ad and ad["cluster_id"])
            if cluster_id is None:
                raise ValueError("this ad has no text cluster yet")
            seller_id = None
        else:
            seller_id = seller_id or (ad and ad["seller_id"])
            if not seller_id:
                raise ValueError("need a seller")
            cluster_id = None
        self.store.execute("INSERT INTO notes(seller_id, cluster_id, adv_no, kind, text, at) VALUES(?,?,?,?,?,?)",
                  (seller_id, cluster_id, adv_no, kind, text.strip(), time.time()))
        self.store.log("note", seller_id or f"cluster {cluster_id}", f"{kind}: {text}", seller_id, cluster_id)
        self._push_owner(seller_id, cluster_id)
        self.emit({"type": "history"})

    def del_note(self, note_id):
        row = self.store.query("SELECT seller_id, cluster_id FROM notes WHERE id=?", (note_id,))
        if not row:
            raise ValueError("unknown note")
        self.store.execute("DELETE FROM notes WHERE id=?", (note_id,))
        self.store.log("note_deleted", row[0]["seller_id"] or f"cluster {row[0]['cluster_id']}", str(note_id),
                    row[0]["seller_id"], row[0]["cluster_id"])
        self._push_owner(row[0]["seller_id"], row[0]["cluster_id"])
        self.emit({"type": "history"})

    def _push_owner(self, sid, cid):
        if sid:
            self._push_seller(sid)
        if cid is not None:
            self._push_cluster(cid)

    def _push_cluster(self, cid):
        for row in self.store.query("SELECT adv_no FROM ads WHERE cluster_id=? AND gone_at IS NULL", (cid,)):
            self.push(row["adv_no"])

    def _requeue_cluster(self, cid):
        for row in self.store.query("SELECT adv_no FROM ads WHERE cluster_id=? AND gone_at IS NULL", (cid,)):
            self.classify(row["adv_no"])
            self.push(row["adv_no"])

    def _push_seller(self, sid):
        for row in self.store.query("SELECT adv_no FROM ads WHERE seller_id=? AND gone_at IS NULL", (sid,)):
            self.push(row["adv_no"])

    def _requeue_seller(self, sid):
        for row in self.store.query("SELECT adv_no, price, text_key FROM ads WHERE seller_id=? AND gone_at IS NULL "
                           "AND bucket='pending'", (sid,)):
            if row["text_key"] is None:  # first seen while muted: its text was never fetched
                ad = self.ad(row["adv_no"])
                if self.listing_ok(sid, json.loads(ad["data"])):
                    self.want_profile(sid, row["price"], 1)
            else:
                self.classify(row["adv_no"])

    def _requeue_pending(self):
        for row in self.store.query("SELECT adv_no FROM ads WHERE gone_at IS NULL AND bucket='pending' AND text_key IS NOT NULL"):
            self.classify(row["adv_no"])

    # ---------------------------------------------------------------- queues
    def want_profile(self, sid, price, tier=1):
        if not sid or self.is_muted(sid):
            return  # a muted seller's text is fetched on the first scan after the mute ends
        with self.cv:
            if sid in self.enrich_set:
                return
            self.enrich_set.add(sid)
            heapq.heappush(self.enrich_q, (0 if self.is_promoted(sid) else tier, -(price or 0), next(self.seq), sid))
            self.cv.notify_all()

    def want_llm(self, adv_no):
        ad = self.ad(adv_no)
        if not ad or self.ad_muted(ad) or not self.listing_ok(ad["seller_id"], json.loads(ad["data"])):
            return  # muted: back via _requeue_*; outside the listing filters: back via _refilter
        with self.cv:
            if adv_no in self.llm_set:
                return
            self.llm_set.add(adv_no)
            heapq.heappush(self.llm_q, (self._tier(ad["seller_id"], json.loads(ad["data"])), -(ad["price"] or 0),
                                        next(self.seq), adv_no))
            self.cv.notify_all()

    def _reprioritize(self):
        """Filters changed: drop queued work the listing filters now exclude, and queue what they
        now let in (text not fetched yet -> profile; not read yet -> model)."""
        with self.cv:
            # In place, never rebind: a worker blocked in _pop holds these very objects, and on a new
            # list it would wait forever (seen: a filter change while disarmed froze profiles and
            # the model for 20 min while the scanner kept running).
            for container in (self.llm_q, self.llm_set, self.enrich_q, self.enrich_set):
                container.clear()
        now = time.time()
        for row in self.store.query("SELECT * FROM ads WHERE gone_at IS NULL"):
            ad = dict(row)
            data = json.loads(ad["data"])
            if self.ad_muted(ad, now) or not self.listing_ok(ad["seller_id"], data):
                continue
            if ad["text_key"] is None or (ad["text_at"] is not None and
                                         now - ad["text_at"] > self.settings["profile_refresh_min"] * 60):
                self.want_profile(ad["seller_id"], ad["price"])
            elif ad["text_key"] and self.store.extraction(ad["text_key"]) is None:
                self.classify(ad["adv_no"])
        self._breakdown_cache = None

    def _pop(self, heap, members):
        """`heap` and `members` must stay the same objects for the engine's life (see _reprioritize)."""
        with self.cv:
            while not (heap and self.armed()):
                if self.stop.is_set():
                    return None
                self.cv.wait(1)
            item = heapq.heappop(heap)[-1]
            members.discard(item)
            return item

    # ---------------------------------------------------------------- threads
    def _sleep_unless(self, wake, secs):
        wake.wait(secs)
        wake.clear()

    def _scanner(self):
        if not self.armed():
            self._sleep_unless(self.wake_scan, 1)
            return
        started_at, seen, page = time.time(), set(), 1
        complete = False
        while self.armed():
            rows, total = self.client.search_page(page, fiat=p2p_filter.FIAT, asset=p2p_filter.ASSET)
            pages = -(-total // binance.PAGE_ROWS) if total else page
            if self.settings["max_pages"]:
                pages = min(pages, self.settings["max_pages"])
            self.stat["scan_page"], self.stat["scan_pages"] = page, pages
            for row in rows:
                if row.get("adv", {}).get("asset") == p2p_filter.ASSET:
                    seen.add(self.upsert(row["adv"], row["advertiser"]))
            if not rows or page >= pages:
                complete = True
                break
            # The list comes best price first (highest, for selling the asset). Once a page ends below the
            # minimum price, every later page is below it too: stop paging. Checked on the page's own
            # order so an unsorted answer never cuts a scan short. Ads not seen are marked gone below
            # and come back the moment a lower minimum lets the scan reach them.
            low = self.settings["filters"]["normal"]["price_min"]
            prices = [_f(row["adv"].get("price")) for row in rows]
            if low and None not in prices and prices == sorted(prices, reverse=True) and prices[-1] < low:
                self.stat["scan_cut_at"] = prices[-1]
                complete = True
                break
            self.stat["scan_cut_at"] = None
            page += 1
        self.stat["scan_page"] = None
        if not complete:
            return
        # Only a FULL scan proves absence. last_seen < t0 keeps ads a promoted poll saw meanwhile.
        gone = [row["adv_no"] for row in self.store.query("SELECT adv_no, last_seen FROM ads WHERE gone_at IS NULL AND last_seen < ?",
                                               (started_at,)) if row["adv_no"] not in seen]
        self.mark_gone(gone)
        self.stat.update(scans=self.stat["scans"] + 1, last_scan_s=round(time.time() - started_at, 1), last_scan_at=time.time())
        self._sleep_unless(self.wake_scan, self.settings["scan_pause_s"])

    def _ingest_profile(self, sid, prof, promoted):
        profile_user = prof.get("userDetailVo") or {}
        stats = binance.seller_stats(prof)
        self.store.put_seller_stats(sid, profile_user.get("nickName"), stats)
        listed = set()
        for item in prof.get("buyList") or []:
            if item.get("asset") != p2p_filter.ASSET or item.get("fiatUnit") != p2p_filter.FIAT:
                continue
            if promoted and item.get("advStatus") not in (1, None):
                continue
            known = self.ad(item["advNo"])
            user = {**profile_user, "userType": (json.loads(known["data"]).get("user_type") if known else None),
                    "positiveRate": (json.loads(known["data"]).get("positive_rate") if known else None)}
            if self.upsert(item, user, text_src=item, create=promoted):
                listed.add(item["advNo"])
        return listed

    def _enricher(self):
        sid = self._pop(self.enrich_q, self.enrich_set)
        if not sid:
            return
        if self.is_promoted(sid):
            return  # the promoted poller reads this seller every promoted_poll_s anyway
        now = time.time()
        if not any(self.listing_ok(sid, json.loads(row["data"])) and (row["text_key"] is None or (
                row["text_at"] is not None and now - row["text_at"] > self.settings["profile_refresh_min"] * 60))
                for row in self.store.query("SELECT data, text_key, text_at FROM ads WHERE seller_id=? AND gone_at IS NULL", (sid,))):
            return  # filters changed while it waited: nothing of this seller needs a text now
        prof = self.client.profile(sid)
        listed = self._ingest_profile(sid, prof, promoted=False)
        # Ads search showed but the profile does not list: fall back to the detail call once.
        for row in self.store.query("SELECT adv_no, data FROM ads WHERE seller_id=? AND gone_at IS NULL AND text_key IS NULL", (sid,)):
            if row["adv_no"] not in listed and self.armed():
                detail = self.client.detail(row["adv_no"])
                data = json.loads(row["data"])
                self.upsert(detail or {"advNo": row["adv_no"]}, {"userNo": sid, "nickName": data.get("advertiser")},
                            text_src=detail or {})

    def _promoted(self):
        if not self.armed():
            self._sleep_unless(self.wake_promoted, 1)
            return
        now = time.time()
        for row in self.store.query("SELECT seller_id FROM sellers WHERE promote_until > ?", (now,)):
            sid = row["seller_id"]
            listed = self._ingest_profile(sid, self.client.profile(sid), promoted=True)
            # A promoted seller's profile is the source of truth for their ads: absent = offline.
            gone = [row["adv_no"] for row in self.store.query("SELECT adv_no FROM ads WHERE seller_id=? AND gone_at IS NULL", (sid,))
                    if row["adv_no"] not in listed]
            self.mark_gone(gone)
        self._sleep_unless(self.wake_promoted, self.settings["promoted_poll_s"])

    def _llm(self):
        adv_no = self._pop(self.llm_q, self.llm_set)
        if not adv_no:
            return
        ad = self.ad(adv_no)
        if not ad or ad["gone_at"] is not None or not ad["text_key"] or self.ad_muted(ad):
            return
        if self.store.extraction(ad["text_key"]) is None and not self.listing_ok(ad["seller_id"], json.loads(ad["data"])):
            return  # filters changed while it waited
        if self.store.extraction(ad["text_key"]) is None:
            data = json.loads(ad["data"])
            text = p2p_filter.model_text(data.get("description"), data.get("auto_reply"))
            self.stat["llm_busy"] = json.loads(ad["data"]).get("advertiser")
            started_at = time.time()
            try:
                fields = self.extract(text)
            except Exception as error:  # noqa: BLE001 - ollama down: keep the ad pending, retry later
                self.error(f"model: {type(error).__name__}: {error}")
                self.stat["llm_busy"] = None
                self.stop.wait(20)
                self.want_llm(adv_no)
                return
            secs = time.time() - started_at
            self.store.put_extraction(ad["text_key"], fields, secs)
            self.stat["llm_busy"] = None
            self.stat["llm_done"] += 1
            self.stat["llm_secs"] = (self.stat["llm_secs"] + [secs])[-50:]
        # every alive ad with this text gets its bucket now, not just the one that was queued
        for row in self.store.query("SELECT adv_no FROM ads WHERE text_key=? AND gone_at IS NULL", (ad["text_key"],)):
            self.classify(row["adv_no"])

    def _house(self):
        now = time.time()
        for field, after in (("mute_until", self._requeue_seller), ("promote_until", None)):
            for row in self.store.query(f"SELECT seller_id FROM sellers WHERE {field} IS NOT NULL AND {field} <= ?", (now,)):
                self.store.set_seller_time(row["seller_id"], field, None)
                self.store.log(field.split("_")[0] + "_expired", row["seller_id"], seller_id=row["seller_id"])
                if after:
                    after(row["seller_id"])
                self._push_seller(row["seller_id"])
                self.emit({"type": "sellers", "sellers": self.sellers_lists()})
        for row in self.store.query("SELECT cluster_id FROM cluster_mutes WHERE until <= ?", (now,)):
            self.store.execute("DELETE FROM cluster_mutes WHERE cluster_id=?", (row["cluster_id"],))
            self.store.log("cluster_mute_expired", f"cluster {row['cluster_id']}", cluster_id=row["cluster_id"])
            self._requeue_cluster(row["cluster_id"])
            self.emit({"type": "sellers", "sellers": self.sellers_lists()})
        self.integ.sweep()  # cards a filter change / unmute let in never went through push()
        self.stop.wait(5)

    def _sender(self):
        self.integ.run(self.stop)
