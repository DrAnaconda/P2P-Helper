"""SQLite state of the service. One connection behind one lock: a handful of threads, ~1000 ads,
so contention is nothing and this keeps every write ordered."""
import json
import sqlite3
import threading
import time

SCHEMA = """
CREATE TABLE IF NOT EXISTS ads (
  adv_no TEXT PRIMARY KEY,
  seller_id TEXT,
  price REAL,
  prev_price REAL,
  data TEXT,              -- flattened ad (binance.flatten), description included once fetched
  text_key TEXT,          -- p2p_filter.text_key(description); NULL = text not fetched yet
  text_at REAL,           -- when the description was fetched
  bucket TEXT,            -- pass/review/business/reject, or pending while waiting for the model
  reasons TEXT,
  first_seen REAL,
  last_seen REAL,
  gone_at REAL            -- not in the last full scan (and not seen by a promoted-seller poll)
);
CREATE INDEX IF NOT EXISTS ads_seller ON ads(seller_id);
CREATE TABLE IF NOT EXISTS sellers (
  seller_id TEXT PRIMARY KEY,
  nick TEXT,
  stats TEXT,             -- binance.seller_stats
  profile_at REAL,
  mute_until REAL,
  promote_until REAL,
  mark TEXT,              -- NULL | flagged (bait cases on record: tracking only) | blocked (every ad -> reject)
  mark_reason TEXT,       -- why it was blocked by hand
  mark_at REAL
);
-- What sellers.json used to hold (moved here because hand edits of a file raced the engine's own
-- writes, and a case on an ad the service built had adv_no null, so it was recorded again on every
-- classify). adv_no is '' when unknown, never NULL: the UNIQUE below treats NULLs as distinct.
CREATE TABLE IF NOT EXISTS seller_cases (
  seller_id TEXT, adv_no TEXT NOT NULL DEFAULT '', price TEXT, reason TEXT, evidence TEXT, at REAL,
  UNIQUE (seller_id, adv_no, reason)
);
CREATE TABLE IF NOT EXISTS extractions (
  text_key TEXT PRIMARY KEY,   -- includes model + prompt version, see p2p_filter.text_key
  fields TEXT,
  secs REAL,
  at REAL
);
CREATE TABLE IF NOT EXISTS skips (
  adv_no TEXT,
  text_key TEXT,          -- a skipped ad comes back if its description changes
  at REAL,
  PRIMARY KEY (adv_no, text_key)
);
CREATE TABLE IF NOT EXISTS notes (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  seller_id TEXT,
  adv_no TEXT,            -- the ad it was written on (context only; notes apply to the seller)
  kind TEXT,              -- note | contradiction (contradiction sinks the seller in the feed)
  text TEXT,
  field TEXT,             -- unused: a planned per-seller field correction that was never built;
  value TEXT,             --   both columns stay so older databases keep the same shape
  at REAL
);
CREATE INDEX IF NOT EXISTS notes_seller ON notes(seller_id);
CREATE TABLE IF NOT EXISTS texts (sha TEXT PRIMARY KEY, text TEXT, cluster_id INTEGER, first_seen REAL);
CREATE INDEX IF NOT EXISTS texts_cluster ON texts(cluster_id);
CREATE TABLE IF NOT EXISTS clusters (cluster_id INTEGER PRIMARY KEY AUTOINCREMENT, leader_sha TEXT, created REAL);
CREATE TABLE IF NOT EXISTS seller_texts (
  seller_id TEXT, sha TEXT, first_seen REAL, last_seen REAL, PRIMARY KEY (seller_id, sha)
);
CREATE TABLE IF NOT EXISTS cluster_mutes (cluster_id INTEGER PRIMARY KEY, until REAL);
CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS actions (at REAL, action TEXT, target TEXT, detail TEXT);
-- Buy side (service/buyside.py): ads where you buy the asset. Kept apart from `ads`, which the
-- model, the rules and the feed all read; nothing on this side is classified.
CREATE TABLE IF NOT EXISTS buy_ads (
  adv_no TEXT PRIMARY KEY, seller_id TEXT, price REAL, prev_price REAL,
  data TEXT,              -- binance.flatten; description once fetched (NULL = not yet)
  text_at REAL, first_seen REAL, last_seen REAL, gone_at REAL
);
CREATE TABLE IF NOT EXISTS buy_hidden (
  kind TEXT, target TEXT,  -- ad + adv_no (back when its price drops below `price`) | seller + seller_id (back at `until`)
  until REAL, price REAL, at REAL, PRIMARY KEY (kind, target)
);
CREATE INDEX IF NOT EXISTS actions_at ON actions(at);
"""


class Store:
    def __init__(self, path):
        self.db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.lock = threading.RLock()
        with self.lock:
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.executescript(SCHEMA)
            backfill = False
            for table, col in (("ads", "cluster_id INTEGER"), ("notes", "cluster_id INTEGER"), ("sellers", "mark TEXT"),
                               ("sellers", "mark_reason TEXT"), ("sellers", "mark_at REAL"),
                               ("actions", "seller_id TEXT"), ("actions", "cluster_id INTEGER")):
                cols = {row[1] for row in self.db.execute(f"PRAGMA table_info({table})")}
                if col.split()[0] not in cols:  # added after the first deploy; CREATE IF NOT EXISTS skips it
                    self.db.execute(f"ALTER TABLE {table} ADD COLUMN {col}")
                    backfill |= table == "actions"
            if backfill:
                self._backfill_actions()
            self.db.execute("CREATE INDEX IF NOT EXISTS actions_seller ON actions(seller_id)")

    def _backfill_actions(self):
        """Rows logged before actions had a seller_id column named the ad (skip, mute, promote) or
        the seller (note, unmute) or "cluster N" in `target`. Work out who it was, once."""
        db = self.db
        db.execute("UPDATE actions SET seller_id=(SELECT seller_id FROM ads WHERE ads.adv_no=actions.target) "
                   "WHERE seller_id IS NULL AND target IN (SELECT adv_no FROM ads)")
        db.execute("UPDATE actions SET seller_id=target WHERE seller_id IS NULL AND target IN (SELECT seller_id FROM sellers)")
        db.execute("UPDATE actions SET cluster_id=CAST(substr(target, 9) AS INTEGER) WHERE target LIKE 'cluster %'")

    def query(self, sql, args=()):
        with self.lock:
            return self.db.execute(sql, args).fetchall()

    def execute(self, sql, args=()):
        with self.lock:
            self.db.execute(sql, args)

    # settings
    def get_settings(self, defaults):
        rows = {row["key"]: json.loads(row["value"]) for row in self.query("SELECT key, value FROM settings")}
        return {key: rows.get(key, value) for key, value in defaults.items()}

    def put_setting(self, key, value):
        self.execute("INSERT INTO settings(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
               (key, json.dumps(value)))

    # extractions
    def extraction(self, key):
        row = self.query("SELECT fields FROM extractions WHERE text_key=?", (key,))
        return json.loads(row[0]["fields"]) if row else None

    def put_extraction(self, key, fields, secs):
        self.execute("INSERT OR REPLACE INTO extractions VALUES(?, ?, ?, ?)", (key, json.dumps(fields, ensure_ascii=False),
                                                                         secs, time.time()))

    def import_extractions(self, cache):
        """Seed from the CLI's cache/extract.json (same keys); keys of other models/prompts never hit."""
        with self.lock:
            count = self.db.execute("SELECT COUNT(*) FROM extractions").fetchone()[0]
            if count:
                return 0
            self.db.executemany("INSERT OR IGNORE INTO extractions VALUES(?, ?, NULL, ?)",
                                [(key, json.dumps(value, ensure_ascii=False), time.time()) for key, value in cache.items()])
            return len(cache)

    # sellers
    def seller(self, sid):
        row = self.query("SELECT * FROM sellers WHERE seller_id=?", (sid,))
        return dict(row[0]) if row else None

    def touch_seller(self, sid, nick):
        self.execute("INSERT INTO sellers(seller_id, nick) VALUES(?, ?) ON CONFLICT(seller_id) DO UPDATE SET nick=COALESCE(excluded.nick, sellers.nick)",
               (sid, nick))

    def put_seller_stats(self, sid, nick, stats):
        self.touch_seller(sid, nick)
        self.execute("UPDATE sellers SET stats=?, profile_at=? WHERE seller_id=?",
               (json.dumps(stats, ensure_ascii=False), time.time(), sid))

    def set_seller_time(self, sid, field, until):
        assert field in ("mute_until", "promote_until")
        self.execute(f"UPDATE sellers SET {field}=? WHERE seller_id=?", (until, sid))

    def log(self, action, target, detail="", seller_id=None, cluster_id=None):
        """seller_id / cluster_id: who a user action was about, for the History tab."""
        self.execute("INSERT INTO actions(at, action, target, detail, seller_id, cluster_id) VALUES(?, ?, ?, ?, ?, ?)",
               (time.time(), action, target, detail, seller_id, cluster_id))

    # seller marks (flagged / blocked) and their cases
    def mark(self, sid):
        """-> {"status", "reason", "at", "cases": [...]} or None when the seller has no mark."""
        seller = self.seller(sid) if sid else None
        if not seller or not seller.get("mark"):
            return None
        cases = [dict(row) for row in self.query("SELECT adv_no, price, reason, evidence, at FROM seller_cases "
                                         "WHERE seller_id=? ORDER BY at", (sid,))]
        for case in cases:
            case["date"] = time.strftime("%Y-%m-%d", time.localtime(case["at"])) if case["at"] else "?"
        return {"status": seller["mark"], "reason": seller.get("mark_reason"), "at": seller.get("mark_at"), "cases": cases}

    def add_case(self, sid, adv_no, price, reason, evidence="", at=None):
        """One bait case; idempotent per (seller, ad, reason). Flags the seller unless it is
        blocked already (never downgrades a hand block). -> True if the case is new."""
        with self.lock:
            current = self.db.execute("INSERT OR IGNORE INTO seller_cases VALUES(?, ?, ?, ?, ?, ?)",
                                  (sid, adv_no or "", None if price is None else str(price), reason, evidence or "",
                                   at or time.time()))
            if not current.rowcount:
                return False
            self.db.execute("INSERT INTO sellers(seller_id) VALUES(?) ON CONFLICT(seller_id) DO NOTHING", (sid,))
            self.db.execute("UPDATE sellers SET mark='flagged', mark_at=? WHERE seller_id=? AND mark IS NULL",
                            (at or time.time(), sid))  # the case's own time: an import must not look like new activity
            return True

    def set_mark(self, sid, mark, reason=None):
        self.execute("UPDATE sellers SET mark=?, mark_reason=?, mark_at=? WHERE seller_id=?",
               (mark, reason, time.time() if mark else None, sid))

    def import_sellers_json(self, sellers):
        """One-time import of the old sellers.json ({userNo: {status, nicks, cases}})."""
        count = 0
        for sid, entry in (sellers or {}).items():
            nick = (entry.get("nicks") or [None])[-1]
            self.touch_seller(sid, nick)
            for case in entry.get("cases") or []:
                try:
                    at = time.mktime(time.strptime(case.get("date") or "", "%Y-%m-%d"))
                except ValueError:
                    at = None
                count += self.add_case(sid, case.get("adv_no"), case.get("price"), case.get("reason") or "?", case.get("evidence"), at)
            if entry.get("status") in ("flagged", "blocked"):
                self.execute("UPDATE sellers SET mark=?, mark_at=COALESCE(mark_at, ?) WHERE seller_id=?",
                       (entry["status"], time.time(), sid))
        return count
