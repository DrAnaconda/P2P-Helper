"""Buy side: ads where YOU buy the asset (the advertiser sells it), reviewed by hand.

No model and no rules. On this side the hunt is a low price at a large amount, and the conditions
are an expense to read, not income to protect, so the job is only to keep the market current,
fetch the text of every ad that fits, and list them cheapest first.

  scan   search tradeType BUY (taker view) -> listing fields. The list comes cheapest first, so
         paging stops once a page ends above `price_max`. Ads missing from a FULL scan are gone.
  texts  one detail call per WANTED ad (fits amount / price / methods) whose text is missing or
         older than `text_refresh_min`, cheapest first, at most TEXTS_PER_ROUND per round, so a
         wide filter never turns one round into hundreds of calls.

Shares the engine's Binance client (one rate for every call) and its SQLite file. Off by default
and independent of the sell side's ARM. A 418 stops both sides; a 429 already pauses every caller
inside the client.
"""
import json
import threading
import time
import traceback

import p2p_filter

from . import binance

DEFAULTS = {
    "on": False,
    "amount": 0,             # fiat you want to pay; the ad must accept it (min <= amount <= effective max)
    "price_max": 0.0,        # 0 = no cap; also where the scan stops paging
    "pay_methods": [],       # empty = any; else the ad must offer at least one
    "scan_pause_s": 30,
    "text_refresh_min": 60,
}
TEXTS_PER_ROUND = 25
MAX_PAGES = 40               # ~400 ads on 2026-11-27; a cap against a runaway `total`
HIDE_SELLER_MAX_S = 365 * 86400


def _num(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def effective_max(data):
    """What one order can really be: the ad's max, capped by the asset it still has to sell."""
    top, available, price = _num(data.get("max_fiat")), _num(data.get("available")), _num(data.get("price"))
    stock = available * price if available is not None and price else None
    if top is None:
        return stock
    return min(top, stock) if stock is not None else top


def wanted(data, settings):
    """-> None if the ad fits the buy filters, else the first reason it does not."""
    amount, price = settings["amount"], _num(data.get("price"))
    if settings["price_max"] and (price is None or price > settings["price_max"]):
        return "price"
    if amount:
        low, top = _num(data.get("min_fiat")) or 0, effective_max(data)
        if amount < low or (top is not None and amount > top):
            return "amount"
    if settings["pay_methods"] and not set(settings["pay_methods"]) & set(data.get("pay_methods") or []):
        return "pay method"
    return None


def clean(old, patch):
    out = dict(old)
    for key, value in (patch or {}).items():
        if key not in DEFAULTS:
            continue
        if key == "on":
            out[key] = bool(value)
        elif key == "pay_methods":
            out[key] = sorted({str(method) for method in value or []})
        elif key == "price_max":
            out[key] = max(0.0, float(value or 0))
        else:
            out[key] = max(0, int(float(value or 0)))
    out["scan_pause_s"] = max(out["scan_pause_s"], 5)  # never back to back: the sell side shares the rate
    return out


class BuyWatcher:
    def __init__(self, store, client, on_ban=None):
        self.store = store
        self.client = client
        self.on_ban = on_ban or (lambda: None)
        stored = (store.get_settings({"buy": {}}) or {}).get("buy") or {}
        self.settings = clean(DEFAULTS, stored)
        self.stop = threading.Event()
        self.wake = threading.Event()
        self.stat = {"scans": 0, "page": None, "pages": None, "cut_at": None, "last_scan_at": None,
                     "last_scan_s": None, "texts": 0, "errors": []}

    # ---------------------------------------------------------------- lifecycle
    def start(self):
        threading.Thread(target=self._guard, name="buy", daemon=True).start()

    def _guard(self):
        while not self.stop.is_set():
            try:
                self._round()
            except binance.Banned as error:
                self.error(f"{error}. Buy side and sell side stopped; wait before starting again.")
                self.set_settings({"on": False})
                self.on_ban()
            except binance.Throttled as error:
                self.error(str(error))
            except Exception as error:  # noqa: BLE001 - the thread must never die silently
                self.error(f"{type(error).__name__}: {error}")
                traceback.print_exc()
                self.stop.wait(5)

    def error(self, msg):
        self.stat["errors"] = (self.stat["errors"] + [{"at": time.time(), "msg": msg}])[-5:]
        print("ERROR buy:", msg, flush=True)

    def set_settings(self, patch):
        new = clean(self.settings, patch)
        changed = {key: value for key, value in new.items() if self.settings.get(key) != value}
        if changed:
            self.settings = new
            self.store.put_setting("buy", new)
            self.store.log("buy_settings", "", json.dumps(changed, ensure_ascii=False))
            self.wake.set()  # a new filter or ON takes effect now, not after the pause
        return changed

    # ---------------------------------------------------------------- one round
    def _round(self):
        if not self.settings["on"]:
            self.wake.wait(1)
            self.wake.clear()
            return
        if self.scan():
            self.fetch_texts()
        self.wake.wait(self.settings["scan_pause_s"])
        self.wake.clear()

    def scan(self):
        """One pass over the list. -> True if it was complete (and absence was recorded)."""
        started, seen, page = time.time(), set(), 1
        while self.settings["on"]:
            rows, total = self.client.search_page(page, fiat=_market()[1], asset=_market()[0], side="BUY")
            pages = min(-(-total // binance.PAGE_ROWS) if total else page, MAX_PAGES)
            self.stat["page"], self.stat["pages"] = page, pages
            for row in rows:
                if row.get("adv", {}).get("asset") == _market()[0]:
                    seen.add(self.upsert(row["adv"], row["advertiser"]))
            if not rows or page >= pages:
                break
            # Cheapest first. Once a page ENDS above the cap, every later page is above it too.
            # Checked on the page's own order, so an unsorted answer never cuts a scan short.
            cap = self.settings["price_max"]
            prices = [_num(row["adv"].get("price")) for row in rows]
            if cap and None not in prices and prices == sorted(prices) and prices[-1] > cap:
                self.stat["cut_at"] = prices[-1]
                break
            self.stat["cut_at"] = None
            page += 1
        else:
            return False  # switched off mid-scan: absence is not proven
        self.stat["page"] = None
        gone = [row["adv_no"] for row in self.store.query(
            "SELECT adv_no FROM buy_ads WHERE gone_at IS NULL AND last_seen < ?", (started,)) if row["adv_no"] not in seen]
        now = time.time()
        for adv_no in gone:
            self.store.execute("UPDATE buy_ads SET gone_at=? WHERE adv_no=?", (now, adv_no))
        self.stat.update(scans=self.stat["scans"] + 1, last_scan_at=now, last_scan_s=round(now - started, 1))
        return True

    def upsert(self, adv, user):
        data = binance.flatten(adv, user)
        adv_no, price, now = data["adv_no"], _num(data["price"]), time.time()
        row = self.store.query("SELECT price, data FROM buy_ads WHERE adv_no=?", (adv_no,))
        if row:
            old = json.loads(row[0]["data"])
            for key in ("description", "auto_reply", "buyer_reg_days_min", "buyer_kyc_required", "tags", "created", "updated"):
                data[key] = old.get(key)  # the listing never carries the text; keep the fetched one
            moved = row[0]["price"] is not None and price is not None and abs(row[0]["price"] - price) >= 0.005
            self.store.execute("UPDATE buy_ads SET seller_id=?, price=?, prev_price=CASE WHEN ? THEN price ELSE prev_price END, "
                               "data=?, last_seen=?, gone_at=NULL WHERE adv_no=?",
                               (data["advertiser_id"], price, int(moved), json.dumps(data, ensure_ascii=False), now, adv_no))
        else:
            self.store.execute("INSERT INTO buy_ads(adv_no, seller_id, price, data, first_seen, last_seen) VALUES(?,?,?,?,?,?)",
                               (adv_no, data["advertiser_id"], price, json.dumps(data, ensure_ascii=False), now, now))
        return adv_no

    def fetch_texts(self):
        stale = time.time() - self.settings["text_refresh_min"] * 60
        todo = []
        for row in self.store.query("SELECT adv_no, data, text_at FROM buy_ads WHERE gone_at IS NULL ORDER BY price"):
            data = json.loads(row["data"])
            if (row["text_at"] or 0) < stale and wanted(data, self.settings) is None and not self.hidden(data):
                todo.append(row["adv_no"])
        for adv_no in todo[:TEXTS_PER_ROUND]:
            if not self.settings["on"]:
                return
            detail = self.client.detail(adv_no)
            row = self.store.query("SELECT data FROM buy_ads WHERE adv_no=?", (adv_no,))
            if not row:
                continue
            data = json.loads(row[0]["data"])
            texts = binance.flatten(detail or {"advNo": adv_no}, {}, text_src=detail or {})
            for key in ("description", "auto_reply", "buyer_reg_days_min", "buyer_kyc_required", "tags", "created", "updated"):
                data[key] = texts.get(key)
            self.store.execute("UPDATE buy_ads SET data=?, text_at=? WHERE adv_no=?",
                               (json.dumps(data, ensure_ascii=False), time.time(), adv_no))
            self.stat["texts"] += 1

    # ---------------------------------------------------------------- hiding
    def hidden(self, data, now=None):
        """An ad hidden by hand comes back when its price drops below the price it was hidden at.
        A hidden seller comes back when the time runs out."""
        now = now or time.time()
        rows = self.store.query("SELECT kind, until, price FROM buy_hidden WHERE (kind='ad' AND target=?) OR (kind='seller' AND target=?)",
                                (data["adv_no"], data.get("advertiser_id") or ""))
        for row in rows:
            if row["kind"] == "seller" and (row["until"] or 0) > now:
                return "seller hidden"
            if row["kind"] == "ad" and (row["price"] is None or (_num(data.get("price")) or 0) >= row["price"] - 0.005):
                return "ad hidden"
        return None

    def action(self, kind, adv_no=None, seller_id=None, secs=None):
        now = time.time()
        if kind == "hide":
            row = self.store.query("SELECT price FROM buy_ads WHERE adv_no=?", (adv_no,))
            if not row:
                raise ValueError("no such ad")
            self.store.execute("INSERT OR REPLACE INTO buy_hidden(kind, target, until, price, at) VALUES('ad', ?, NULL, ?, ?)",
                               (adv_no, row[0]["price"], now))
        elif kind == "hide_seller":
            secs = min(max(int(secs or 86400), 60), HIDE_SELLER_MAX_S)
            self.store.execute("INSERT OR REPLACE INTO buy_hidden(kind, target, until, price, at) VALUES('seller', ?, ?, NULL, ?)",
                               (seller_id, now + secs, now))
        elif kind == "unhide":
            self.store.execute("DELETE FROM buy_hidden WHERE target=?", (adv_no or seller_id,))
        else:
            raise ValueError(f"unknown action {kind!r}")
        self.store.log("buy_" + kind, adv_no or seller_id or "", str(secs or ""), seller_id=seller_id)

    # ---------------------------------------------------------------- what the page shows
    def listing(self, show="wanted"):
        """Alive ads, cheapest first. show: wanted (fits the filters, not hidden) | hidden | all."""
        now = time.time()
        marks = {row["seller_id"]: dict(row) for row in self.store.query(
            "SELECT seller_id, mark, mute_until, promote_until FROM sellers WHERE mark IS NOT NULL OR mute_until > ? OR promote_until > ?",
            (now, now))}
        notes = {}
        for row in self.store.query("SELECT seller_id, kind, text, at FROM notes ORDER BY at DESC"):
            notes.setdefault(row["seller_id"], []).append({"kind": row["kind"], "text": row["text"], "at": row["at"]})
        out, counts = [], {"alive": 0, "wanted": 0, "hidden": 0, "no_text": 0}
        for row in self.store.query("SELECT * FROM buy_ads WHERE gone_at IS NULL ORDER BY price, adv_no"):
            data = json.loads(row["data"])
            counts["alive"] += 1
            miss, hide = wanted(data, self.settings), self.hidden(data, now)
            if miss is None and not hide:
                counts["wanted"] += 1
                counts["no_text"] += data.get("description") is None
            if hide and miss is None:
                counts["hidden"] += 1
            if (show == "wanted" and (miss or hide)) or (show == "hidden" and not hide):
                continue
            sid = data.get("advertiser_id")
            mark = marks.get(sid) or {}
            out.append({
                "adv_no": row["adv_no"], "price": row["price"], "prev_price": row["prev_price"],
                "first_seen": row["first_seen"], "text_at": row["text_at"], "ad": data,
                "max_effective": effective_max(data), "miss": miss, "hidden": hide,
                # what the sell side knows about this seller: same Binance account, other side
                "sell_side": {"mark": mark.get("mark"), "muted": (mark.get("mute_until") or 0) > now,
                              "promoted": (mark.get("promote_until") or 0) > now, "notes": notes.get(sid, [])[:5]},
            })
        return {"ads": out, "counts": counts, "settings": self.settings, "stat": self.stat,
                "pay_methods": self.pay_methods(), "market": {"asset": _market()[0], "fiat": _market()[1]}}

    def pay_methods(self):
        found = {}
        for row in self.store.query("SELECT data FROM buy_ads WHERE gone_at IS NULL"):
            for method in json.loads(row["data"]).get("pay_methods") or []:
                found[method] = found.get(method, 0) + 1
        return [{"name": name, "ads": count} for name, count in sorted(found.items(), key=lambda item: -item[1])]


def _market():
    return p2p_filter.ASSET, p2p_filter.FIAT
