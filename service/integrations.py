"""Integrations: every card that shows in the feed as pass or review goes out to each enabled
integration. An integration is plain config (a row in SQLite, edited on the Integrations page):

  url, method, headers [{name, value}], body template (JSON), groups that trigger it, min gap between sends.

Template: any JSON. Every string in it may hold `{{path|filter:arg|...}}` placeholders.
  - A string that is exactly one placeholder becomes the raw value (a number stays a number, a list a list).
  - Anything else is text interpolation.
  - Paths are dotted into the context (`vars()` lists them all with sample values); `card.` reaches
    the whole card as the UI gets it.
  - Filters: upper lower trunc:N join:SEP json default:X fixed:N date
  - `{{secret.NAME}}` reads env P2P_SECRET_<NAME>, else /data/secrets/<NAME>, else a secret saved
    from the page. Secrets are never returned by the API, never logged, and masked in previews.
Header values are templates too (that is where the secrets go).

What is sent, once per (integration, ad, text, bucket): a new card, or the same ad after its text
changed or it moved review -> pass. A price change alone sends nothing. Turning an integration on
(or creating it on) records the cards already showing as "baseline" WITHOUT sending them, so
enabling never floods; "Test" sends the top card on demand.
Only while armed: disarmed, nothing new is being found, and a filter change would only replay old cards.
"""
import copy
import datetime
import hashlib
import heapq
import itertools
import json
import os
import re
import threading
import time

import requests

import p2p_filter

TRIGGER_GROUPS = ("pass", "review")
RETRY_AFTER_S = (5, 30, 120)  # then it is recorded as failed
TIMEOUT_S = 15
PLACEHOLDER = re.compile(r"\{\{\s*([^{}]+?)\s*\}\}")
SECRET_MASK = "•••"

SCHEMA = """
CREATE TABLE IF NOT EXISTS integrations (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  name TEXT, enabled INTEGER, url TEXT, method TEXT,
  headers TEXT,      -- JSON [{name, value}]
  template TEXT,     -- the body template, JSON text as typed (kept verbatim so the page shows it back)
  groups TEXT,       -- JSON list, subset of TRIGGER_GROUPS
  min_gap_s REAL,    -- at least this long between two sends to this target
  created REAL, updated REAL
);
CREATE TABLE IF NOT EXISTS deliveries (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  integration_id INTEGER, adv_no TEXT, text_key TEXT, bucket TEXT,
  status TEXT,       -- queued | sent | failed | baseline | test
  attempts INTEGER, code INTEGER, error TEXT, at REAL, nick TEXT, price REAL
);
CREATE UNIQUE INDEX IF NOT EXISTS deliveries_once ON deliveries(integration_id, adv_no, text_key, bucket)
  WHERE status != 'test';
CREATE TABLE IF NOT EXISTS secrets (name TEXT PRIMARY KEY, value TEXT, at REAL);
"""


# ------------------------------------------------------------------ templates
def _get(ctx, path):
    current = ctx
    for part in path.split("."):
        if isinstance(current, dict):
            current = current.get(part)
        elif isinstance(current, list) and part.lstrip("-").isdigit():
            index = int(part)
            current = current[index] if -len(current) <= index < len(current) else None
        else:
            return None
    return current


def _apply(value, filter_spec):
    name, _, arg = filter_spec.partition(":")
    name = name.strip()
    if name == "default":
        return arg if value in (None, "", []) else value
    if name == "json":
        return json.dumps(value, ensure_ascii=False)
    if name == "join":
        return (arg or ", ").join(str(item) for item in value) if isinstance(value, list) else value
    if name == "fixed":
        try:
            return f"{float(value):.{int(arg or 2)}f}"
        except (TypeError, ValueError):
            return value
    if name == "date":
        try:
            return datetime.datetime.fromtimestamp(float(value)).strftime(arg or "%Y-%m-%d %H:%M")
        except (TypeError, ValueError, OSError):
            return value
    text = "" if value is None else value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
    if name == "upper":
        return text.upper()
    if name == "lower":
        return text.lower()
    if name == "trunc":
        limit = int(arg or 200)
        return text if len(text) <= limit else text[: max(limit - 1, 0)] + "…"
    raise ValueError(f"unknown filter «{name}»")


def _eval(expr, ctx, secret):
    path, *flts = [part for part in expr.split("|")]
    path = path.strip()
    value = secret(path[7:]) if path.startswith("secret.") else _get(ctx, path)
    for filter_spec in flts:
        value = _apply(value, filter_spec)
    return value


def expand(template, ctx, secret):
    """Expand placeholders in every string of `tpl` (any JSON value). See the module doc."""
    if isinstance(template, dict):
        return {key: expand(value, ctx, secret) for key, value in template.items()}
    if isinstance(template, list):
        return [expand(value, ctx, secret) for value in template]
    if not isinstance(template, str):
        return template
    match = PLACEHOLDER.fullmatch(template.strip())
    if match:
        return _eval(match.group(1), ctx, secret)

    def one(match):
        value = _eval(match.group(1), ctx, secret)
        return "" if value is None else value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
    return PLACEHOLDER.sub(one, template)


def secrets_used(integ):
    text = json.dumps(integ.get("headers")) + (integ.get("template") or "") + (integ.get("url") or "")
    return sorted({match.group(1).split("|")[0].strip()[7:] for match in PLACEHOLDER.finditer(text)
                   if match.group(1).strip().startswith("secret.")})


# ------------------------------------------------------------------ what a template can use
def _num(item):
    try:
        return float(item)
    except (TypeError, ValueError):
        return None


def summary(card):
    """A ready human message (Telegram and the like): the whole card in a few lines."""
    ad, seller = card["ad"], card["seller"]
    stats = seller.get("stats") or {}
    lines = [f"{card['bucket'].upper()}{' ★promoted' if card.get('promoted') else ''}: {seller.get('nick') or '?'}  "
             f"{_apply(card.get('price'), 'fixed:2')} {p2p_filter.FIAT}"
             + (f" (was {_apply(card['prev_price'], 'fixed:2')})" if card.get("prev_price") else ""),
             f"limits {ad.get('min_fiat')}–{ad.get('max_fiat')} {p2p_filter.FIAT}, {_apply(ad.get('available'), 'default:?')} {p2p_filter.ASSET}",
             "pay: " + ", ".join(ad.get("pay_methods") or [])]
    if stats:
        bits = [f"30d {stats.get('orders_30d') or 0} orders",
                f"{stats.get('sell_orders_30d') or 0}/{stats.get('buy_orders_30d') or 0} sell/buy",
                f"finish {round((stats.get('finish_rate_30d') or 0) * 100)}%" if stats.get("finish_rate_30d") is not None else "",
                f"reg {stats.get('register_days')}d" if stats.get("register_days") is not None else ""]
        lines.append(", ".join(bit for bit in bits if bit))
    if card.get("score") is not None:
        lines.append(f"filters {card['score']}/{card.get('score_total')}" + "".join(
            f"; {miss['field']}={miss['value']} (want {'/'.join(miss['allowed'])})" for miss in card.get("misses") or []))
    if card.get("reasons"):
        lines.append("why: " + "; ".join(card["reasons"]))
    fields = card.get("fields") or {}
    if fields:
        lines.append("read: " + ", ".join(f"{field}={fields.get(field)}" for field in ("payments", "third_party_payers", "destination",
                                                                        "receipts", "seller_account", "fee")))
    if (card.get("cluster") or {}).get("sellers"):
        lines.append("same text as: " + ", ".join(item.get("nick") or "?" for item in card["cluster"]["sellers"][:6]))
    if seller.get("contradiction"):
        lines.append("⚠ contradiction note on this seller/team")
    if ad.get("description"):
        lines += ["", ad["description"].strip()]
    if ad.get("auto_reply"):
        lines += ["", "auto-reply: " + ad["auto_reply"].strip()]
    lines += ["", link(card)]
    return "\n".join(lines)


def link(card):
    sid = card["seller"].get("id")
    return f"https://p2p.binance.com/en/advertiserDetail?advertiserNo={sid}" if sid else ""


def context(card, integ=None):
    ad, seller = card["ad"], card["seller"]
    return {
        "summary": summary(card), "link": link(card),
        "adv_no": card["adv_no"], "bucket": card["bucket"], "reasons": card.get("reasons") or [],
        "score": card.get("score"), "score_total": card.get("score_total"), "misses": card.get("misses") or [],
        "promoted": card.get("promoted"), "price": _num(card.get("price")), "prev_price": _num(card.get("prev_price")),
        "min_fiat": _num(ad.get("min_fiat")), "max_fiat": _num(ad.get("max_fiat")), "available": _num(ad.get("available")),
        "pay_methods": ad.get("pay_methods") or [], "description": ad.get("description") or "",
        "auto_reply": ad.get("auto_reply") or "",
        "nick": seller.get("nick"), "seller_id": seller.get("id"), "stats": seller.get("stats") or {},
        "fields": card.get("fields") or {}, "contradiction": seller.get("contradiction"),
        "team": [item.get("nick") for item in (card.get("cluster") or {}).get("sellers") or []],
        "first_seen": card.get("first_seen"), "now": time.time(),
        "integration": {"id": (integ or {}).get("id"), "name": (integ or {}).get("name")},
        "card": card,
    }


def var_list(ctx, prefix="", depth=0):
    """Every path a template may use, with a short sample (for the page's reference list)."""
    out = []
    for key, value in ctx.items():
        path = prefix + key
        if key == "card" and not prefix:
            out.append({"path": "card", "sample": "the whole card (as the UI gets it): card.ad.*, card.seller.*, ..."})
            continue
        if isinstance(value, dict) and value and depth < 1:
            out += var_list(value, path + ".", depth + 1)
        else:
            sample = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
            out.append({"path": path, "sample": sample if len(sample) <= 90 else sample[:89] + "…"})
    return out


# ------------------------------------------------------------------ config + sending
DEFAULT = {"name": "new webhook", "enabled": False, "url": "https://", "method": "POST",
           "headers": [{"name": "Content-Type", "value": "application/json"}],
           "template": json.dumps({"text": "{{summary}}", "adv_no": "{{adv_no}}", "price": "{{price}}",
                                   "bucket": "{{bucket}}", "link": "{{link}}"}, ensure_ascii=False, indent=2),
           "groups": list(TRIGGER_GROUPS), "min_gap_s": 1.0}


class Integrations:
    def __init__(self, store, engine, data_dir=None, seed_path=None, http=None):
        self.store, self.engine = store, engine
        self.secret_dir = os.path.join(data_dir, "secrets") if data_dir else None
        self.http = http or requests.Session()
        with self.store.lock:
            self.store.db.executescript(SCHEMA)
        self.queue, self.seq, self.cv = [], itertools.count(), threading.Condition()
        self.last_sent = {}
        self.stat = {"sent": 0, "failed": 0, "queued": 0}
        if seed_path and os.path.exists(seed_path) and not self.store.query("SELECT 1 FROM integrations LIMIT 1") \
                and not self.store.query("SELECT 1 FROM settings WHERE key='integrations_seeded'"):
            with open(seed_path) as seed_file:
                for integ in json.load(seed_file):
                    self.save(integ)
            self.store.put_setting("integrations_seeded", True)
        # deliveries queued when the process stopped are resent
        for row in self.store.query("SELECT * FROM deliveries WHERE status='queued'"):
            self._push(time.time(), dict(row))

    # ---------- config
    def _row(self, row):
        integ = dict(row)
        integ["enabled"] = bool(integ["enabled"])
        integ["headers"] = json.loads(integ["headers"] or "[]")
        integ["groups"] = json.loads(integ["groups"] or "[]")
        return integ

    def get(self, iid):
        row = self.store.query("SELECT * FROM integrations WHERE id=?", (iid,))
        return self._row(row[0]) if row else None

    def all(self):
        out = []
        for row in self.store.query("SELECT * FROM integrations ORDER BY id"):
            integ = self._row(row)
            integ["secrets"] = {counts: self._secret(counts) is not None for counts in secrets_used(integ)}
            integ["counts"] = {item["status"]: item["n"] for item in self.store.query(
                "SELECT status, COUNT(*) n FROM deliveries WHERE integration_id=? GROUP BY status", (integ["id"],))}
            out.append(integ)
        return out

    def validate(self, integ):
        template = json.loads(integ["template"])  # ValueError on bad JSON: the page shows it
        if not re.match(r"^https?://[^/\s]+", integ["url"] or ""):
            raise ValueError("url must start with http:// or https://")
        if integ["method"] not in ("POST", "PUT", "PATCH", "GET"):
            raise ValueError("method must be POST, PUT, PATCH or GET")
        sample = context(self._sample_card() or _FAKE_CARD, integ)
        expand(template, sample, lambda name: "x")  # unknown filter -> ValueError
        for header in integ["headers"]:
            expand(header["value"], sample, lambda name: "x")
        return template

    def save(self, patch):
        """Create (no id) or update. -> the saved integration."""
        old = self.get(patch["id"]) if patch.get("id") else None
        integ = copy.deepcopy(old or DEFAULT)
        for key in DEFAULT:
            if key in patch:
                integ[key] = patch[key]
        if isinstance(integ["template"], (dict, list)):
            integ["template"] = json.dumps(integ["template"], ensure_ascii=False, indent=2)
        integ["name"] = str(integ["name"]).strip() or "webhook"
        integ["method"] = str(integ["method"]).upper()
        integ["enabled"] = bool(integ["enabled"])
        integ["headers"] = [{"name": str(header.get("name", "")).strip(), "value": str(header.get("value", ""))}
                         for header in integ["headers"] if str(header.get("name", "")).strip()]
        integ["groups"] = [group for group in TRIGGER_GROUPS if group in (integ["groups"] or [])]
        integ["min_gap_s"] = max(float(integ["min_gap_s"] or 0), 0.0)
        self.validate(integ)
        now = time.time()
        args = (integ["name"], int(integ["enabled"]), integ["url"], integ["method"], json.dumps(integ["headers"], ensure_ascii=False),
                integ["template"], json.dumps(integ["groups"]), integ["min_gap_s"], now)
        with self.store.lock:
            if old:
                self.store.db.execute("UPDATE integrations SET name=?, enabled=?, url=?, method=?, headers=?, template=?, "
                                   "groups=?, min_gap_s=?, updated=? WHERE id=?", args + (old["id"],))
                iid = old["id"]
            else:
                iid = self.store.db.execute("INSERT INTO integrations(name, enabled, url, method, headers, template, groups, "
                                         "min_gap_s, updated, created) VALUES(?,?,?,?,?,?,?,?,?,?)", args + (now,)).lastrowid
        if integ["enabled"] and not (old and old["enabled"]):
            self.baseline(iid)
        self.store.log("integration_save", str(iid), integ["name"])
        return self.get(iid)

    def delete(self, iid):
        self.store.execute("DELETE FROM integrations WHERE id=?", (iid,))
        self.store.execute("DELETE FROM deliveries WHERE integration_id=?", (iid,))
        self.store.log("integration_delete", str(iid))

    # ---------- secrets
    def _secret(self, name):
        if not re.fullmatch(r"[A-Za-z0-9_\-]+", name or ""):
            return None
        value = os.environ.get("P2P_SECRET_" + name.upper().replace("-", "_"))
        if value:
            return value
        path = os.path.join(self.secret_dir, name) if self.secret_dir else None
        if path and os.path.isfile(path):
            with open(path) as secret_file:
                return secret_file.read().strip() or None
        row = self.store.query("SELECT value FROM secrets WHERE name=?", (name,))
        return row[0]["value"] if row else None

    def set_secret(self, name, value):
        if not re.fullmatch(r"[A-Za-z0-9_\-]+", name or ""):
            raise ValueError("secret name: letters, digits, _ and - only")
        if value:
            self.store.execute("INSERT OR REPLACE INTO secrets VALUES(?, ?, ?)", (name, value, time.time()))
        else:
            self.store.execute("DELETE FROM secrets WHERE name=?", (name,))
        self.store.log("secret_set" if value else "secret_clear", name)  # the name only, never the value

    # ---------- the pipeline
    def _sample_card(self):
        for ad in self.store.query("SELECT * FROM ads WHERE gone_at IS NULL AND bucket IN ('pass','review') "
                           "ORDER BY price DESC LIMIT 200"):
            ad = dict(ad)
            if self.engine.visible(ad):
                return self.engine.card(ad)
        return None

    def preview(self, iid=None, patch=None):
        """-> {vars, url, headers, body, error}: the template expanded on the top visible card,
        secrets masked. `patch` previews unsaved edits."""
        integ = copy.deepcopy(self.get(iid) if iid else DEFAULT)
        integ.update({key: value for key, value in (patch or {}).items() if key in DEFAULT})
        card = self._sample_card()
        ctx = context(card or _FAKE_CARD, integ)
        out = {"vars": var_list(ctx), "sample": "top card in the feed" if card else "made-up card (feed is empty)"}
        try:
            template = json.loads(integ["template"]) if isinstance(integ["template"], str) else integ["template"]
            mask = lambda name: SECRET_MASK if self._secret(name) else f"<missing secret {name}>"  # noqa: E731
            out["url"] = expand(integ["url"], ctx, mask)
            out["headers"] = {header["name"]: expand(header["value"], ctx, mask) for header in integ["headers"]}
            out["body"] = expand(template, ctx, mask)
        except ValueError as error:
            out["error"] = str(error)
        return out

    def baseline(self, iid):
        """Record what shows now as already handled, without sending it."""
        count = 0
        for card in self._visible_cards():
            count += self._record(iid, card, "baseline")
        return count

    def _visible_cards(self):
        for ad in self.store.query("SELECT * FROM ads WHERE gone_at IS NULL AND bucket IN ('pass','review')"):
            ad = dict(ad)
            if self.engine.visible(ad):
                yield dict(ad, bucket=self.engine.grade(ad)["group"])  # what the user sees, not the rules' bucket

    @staticmethod
    def content_key(ad):
        """The ad's TEXT identity for "sent once". Not ads.text_key: that hashes model + prompt
        version too, so a prompt bump (v10 -> v11 re-keys every stored ad) would have resent every
        visible card to every target. Stored in deliveries.text_key; old rows hold the prompt-keyed
        value and so resend at most once."""
        data = json.loads(ad["data"]) if isinstance(ad.get("data"), str) else (ad.get("data") or {})
        text = p2p_filter.model_text(data.get("description"), data.get("auto_reply"))
        return hashlib.sha256(text.encode()).hexdigest() if text else ""

    def _record(self, iid, ad, status):
        """-> the new delivery id, or 0 if this (integration, ad, text, bucket) was had before."""
        nick = (self.store.seller(ad["seller_id"]) or {}).get("nick")
        with self.store.lock:
            current = self.store.db.execute(
                "INSERT OR IGNORE INTO deliveries(integration_id, adv_no, text_key, bucket, status, attempts, at, nick, price) "
                "VALUES(?,?,?,?,?,0,?,?,?)",
                (iid, ad["adv_no"], self.content_key(ad), ad["bucket"], status, time.time(), nick, ad["price"]))
            return current.lastrowid if current.rowcount else 0

    def offer(self, ad):
        """The engine calls this for every ad it just showed. Queues it for each enabled
        integration that wants its bucket and has not had this (ad, text, bucket) yet."""
        if ad["bucket"] not in TRIGGER_GROUPS or not self.engine.armed():
            return
        for integ in self.store.query("SELECT id, groups FROM integrations WHERE enabled=1"):
            if ad["bucket"] not in json.loads(integ["groups"] or "[]"):
                continue
            did = self._record(integ["id"], ad, "queued")
            if did:
                self._push(time.time(), {"id": did, "integration_id": integ["id"], "adv_no": ad["adv_no"], "attempts": 0})

    def sweep(self):
        """Catch what offer() missed: cards a filter change, an unmute or an expired skip let in."""
        if not self.engine.armed() or not self.store.query("SELECT 1 FROM integrations WHERE enabled=1 LIMIT 1"):
            return
        for ad in self._visible_cards():
            self.offer(ad)

    def test(self, iid):
        """Send the top card now, whatever was sent before. -> the delivery result."""
        integ = self.get(iid)
        ad = None
        for ad in self._visible_cards():
            break
        card = self.engine.card(dict(self.engine.ad(ad["adv_no"]))) if ad else _FAKE_CARD  # the raw row: card() grades it
        code, err = self._send(integ, card)
        with self.store.lock:
            self.store.db.execute("INSERT INTO deliveries(integration_id, adv_no, text_key, bucket, status, attempts, code, "
                               "error, at, nick, price) VALUES(?,?,?,?,?,1,?,?,?,?,?)",
                               (iid, card["adv_no"], "", card["bucket"], "test", code, err, time.time(),
                                card["seller"].get("nick"), card.get("price")))
        return {"code": code, "error": err, "adv_no": card["adv_no"]}

    def _push(self, due, delivery):
        with self.cv:
            heapq.heappush(self.queue, (due, next(self.seq), delivery))
            self.stat["queued"] = len(self.queue)
            self.cv.notify()

    def _send(self, integ, card):
        """-> (http code or None, error text or None). The body and headers are never logged.
        The error text is stored in `deliveries` and shown on the page, and it can carry a secret:
        a requests exception quotes the URL (a Telegram-style /bot<token>/ path), and a server may
        echo a header back. So every secret value used in this send is masked out of it."""
        used = []

        def secret(name):
            value = self._secret(name) or ""
            if value:
                used.append(value)
            return value

        def masked(text):
            for value in used:
                text = text.replace(value, "***")
            return text

        try:
            ctx = context(card, integ)
            body = expand(json.loads(integ["template"]), ctx, secret)
            headers = {header["name"]: str(expand(header["value"], ctx, secret)) for header in integ["headers"]}
            url = str(expand(integ["url"], ctx, secret))
            missing = [name for name in secrets_used(integ) if not self._secret(name)]
            if missing:
                return None, "missing secret: " + ", ".join(missing)
            request_args = {"params": body} if integ["method"] == "GET" else {"data": json.dumps(body, ensure_ascii=False).encode()}
            response = self.http.request(integ["method"], url, headers=headers, timeout=TIMEOUT_S, **request_args)
            return response.status_code, None if response.status_code < 300 else masked(response.text or "")[:300]
        except ValueError as error:
            return None, masked(f"template: {error}")
        except requests.RequestException as error:
            # mask BEFORE truncating, or a cut could leave a partial secret behind
            return None, masked(f"{type(error).__name__}: {error}")[:200]

    def run(self, stop):
        """Sender thread: one delivery at a time, oldest due first, `min_gap_s` per target."""
        while not stop.is_set():
            with self.cv:
                while not self.queue and not stop.is_set():
                    self.cv.wait(5)
                if stop.is_set():
                    return
                due, _, delivery = self.queue[0]
                gap = self.last_sent.get(delivery["integration_id"], 0) + ((self.get(delivery["integration_id"]) or {}).get("min_gap_s") or 0)
                wait = max(due, gap) - time.time()
                if wait > 0:
                    self.cv.wait(min(wait, 5))
                    continue
                heapq.heappop(self.queue)
                self.stat["queued"] = len(self.queue)
            self._deliver(delivery)

    def _deliver(self, delivery):
        integ = self.get(delivery["integration_id"])
        ad = self.engine.ad(delivery["adv_no"])
        if not integ or not integ["enabled"] or not ad:
            self.store.execute("UPDATE deliveries SET status='failed', error=? WHERE id=?",
                      ("integration off or deleted" if ad else "ad gone", delivery["id"]))
            return
        code, err = self._send(integ, self.engine.card(dict(ad)))
        self.last_sent[integ["id"]] = time.time()
        attempt = delivery["attempts"] + 1
        if err is None:
            self.stat["sent"] += 1
            self.store.execute("UPDATE deliveries SET status='sent', attempts=?, code=?, error=NULL, at=? WHERE id=?",
                      (attempt, code, time.time(), delivery["id"]))
        elif attempt <= len(RETRY_AFTER_S) and not (code and 400 <= code < 500 and code != 429):
            self.store.execute("UPDATE deliveries SET attempts=?, code=?, error=? WHERE id=?", (attempt, code, err, delivery["id"]))
            self._push(time.time() + RETRY_AFTER_S[attempt - 1], dict(delivery, attempts=attempt))
        else:  # a 4xx other than 429 will not fix itself by retrying
            self.stat["failed"] += 1
            self.store.execute("UPDATE deliveries SET status='failed', attempts=?, code=?, error=?, at=? WHERE id=?",
                      (attempt, code, err, time.time(), delivery["id"]))
            self.engine.error(f"integration «{integ['name']}»: {err or code}")

    def deliveries(self, iid, limit=50):
        return [dict(row) for row in self.store.query("SELECT * FROM deliveries WHERE integration_id=? AND status != 'baseline' "
                                           "ORDER BY id DESC LIMIT ?", (iid, limit))]


_FAKE_CARD = {"adv_no": "0", "bucket": "pass", "reasons": ["example"], "fields": {"payments": "single"},
              "price": 48.5, "prev_price": None, "first_seen": 0, "promoted": False,
              "ad": {"min_fiat": "10000", "max_fiat": "50000", "available": "1000", "pay_methods": ["Monobank"],
                     "description": "example description", "auto_reply": ""},
              "seller": {"id": "", "nick": "example", "stats": {}, "contradiction": False}, "cluster": None}
