"""Text memory: which seller used which description, and which descriptions are one template.

Binance P2P is worked by processing teams; one text, or a lightly edited copy of it, across
several nicks usually means one team. Grouping is lexical on purpose:
5-char shingles of the normalised text (lowercase, numbers -> #, punctuation and emoji dropped),
Jaccard against each cluster's first text (leader clustering). No model, deterministic, ~4 ms per
new text against 800 leaders.

Threshold measured on one market snapshot (824 distinct texts, 849 sellers):
  0.5 -> 60 multi-seller clusters, 0.6 -> 46, 0.7 -> 39, 0.8 -> 34.
At 0.6 one cluster already joined a different opening paragraph to a shared template; 0.7 keeps
changed numbers, emoji and small edits together without that. tools/templates.py (bge-m3) groups by
meaning instead, which is wider than "same team".
"""
import hashlib
import re
import threading
import time

import p2p_filter

THRESHOLD = 0.7
SHINGLE_SIZE = 5


norm = p2p_filter.norm_text


def shingles(text):
    return p2p_filter.shingles(text, SHINGLE_SIZE)


def sha(text):
    return hashlib.sha256((text or "").strip().encode()).hexdigest()


class Clusters:
    def __init__(self, store):
        self.store = store
        self.lock = threading.Lock()
        self.leaders = {}  # cluster_id -> shingle set of its first text
        for row in store.query("SELECT c.cluster_id, t.text FROM clusters c JOIN texts t ON t.sha = c.leader_sha"):
            self.leaders[row["cluster_id"]] = shingles(row["text"])

    def record(self, seller_id, text):
        """Remember that `seller_id` shows `text`. -> cluster_id (None for an empty text)."""
        text = (text or "").strip()
        if not text:
            return None
        text_sha, now = sha(text), time.time()
        with self.lock:
            rows = self.store.query("SELECT cluster_id FROM texts WHERE sha=?", (text_sha,))
            if rows:
                cid = rows[0]["cluster_id"]
            else:
                text_shingles = shingles(text)
                best, cid = 0.0, None
                for leader_id, leader_shingles in self.leaders.items():
                    union_size = len(text_shingles | leader_shingles)
                    similarity = len(text_shingles & leader_shingles) / union_size if union_size else 0.0
                    if similarity > best:
                        best, cid = similarity, leader_id
                if best < THRESHOLD:
                    with self.store.lock:
                        current = self.store.db.execute("INSERT INTO clusters(leader_sha, created) VALUES(?, ?)", (text_sha, now))
                        cid = current.lastrowid
                    self.leaders[cid] = text_shingles
                self.store.execute("INSERT INTO texts(sha, text, cluster_id, first_seen) VALUES(?, ?, ?, ?)", (text_sha, text, cid, now))
        if seller_id:
            self.store.execute("INSERT INTO seller_texts(seller_id, sha, first_seen, last_seen) VALUES(?, ?, ?, ?) "
                      "ON CONFLICT(seller_id, sha) DO UPDATE SET last_seen=excluded.last_seen", (seller_id, text_sha, now, now))
        return cid

    def info(self, seller_id, text):
        """Card block: the cluster of this text and every seller who used any text in it."""
        text = (text or "").strip()
        if not text:
            return None
        row = self.store.query("SELECT cluster_id FROM texts WHERE sha=?", (sha(text),))
        if not row:
            return None
        cid = row[0]["cluster_id"]
        sellers = self.store.query("SELECT DISTINCT st.seller_id, s.nick FROM seller_texts st JOIN texts t ON t.sha = st.sha "
                            "LEFT JOIN sellers s ON s.seller_id = st.seller_id WHERE t.cluster_id=? ORDER BY s.nick", (cid,))
        n_texts = self.store.query("SELECT COUNT(*) n FROM texts WHERE cluster_id=?", (cid,))[0]["n"]
        mine = self.store.query("SELECT COUNT(*) n FROM seller_texts WHERE seller_id=?", (seller_id,))[0]["n"]
        return {"id": cid, "texts": n_texts, "seller_texts": mine,
                "sellers": [{"id": seller["seller_id"], "nick": seller["nick"]} for seller in sellers if seller["seller_id"] != seller_id]}

    def seller_history(self, seller_id):
        rows = self.store.query("SELECT t.text, t.cluster_id, st.first_seen, st.last_seen FROM seller_texts st "
                         "JOIN texts t ON t.sha = st.sha WHERE st.seller_id=? ORDER BY st.last_seen DESC", (seller_id,))
        return [dict(row) for row in rows]
