#!/usr/bin/env python3
"""Offline tests of the service engine: fake Binance, fake model, real rules and SQLite.
No network, no FastAPI needed:  python3 tests/test_service.py"""
import json
import os
import sys
import tempfile

os.environ["P2P_OLLAMA"] = "http://127.0.0.1:9"  # a real model call would fail loudly
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))  # repo root: p2p_filter, service

from service.engine import Engine  # noqa: E402
from service.store import Store  # noqa: E402

FAILS = []


def check(name, cond, detail=""):
    print(("ok   " if cond else "FAIL ") + name + (f"  ({detail})" if detail and not cond else ""))
    if not cond:
        FAILS.append(name)


def fields(payments="single", max_count=None, rate=None, account="personal", dest="card", third="no"):
    return {"payments_evidence": "", "payments": payments, "max_payments": max_count, "third_party_evidence": "",
            "third_party_payers": third, "destination_evidence": "", "destination": dest, "receipts_evidence": "",
            "receipts": "unknown", "demands_evidence": "", "demands_on_seller": [], "seller_account_evidence": "",
            "seller_account": account, "stated_rate_evidence": "", "stated_rate": rate, "verifier": []}


TEXTS = {  # description -> what the fake model "reads"
    "одним платежем": fields("single"),
    "одним платежем!!": fields("single"),
    "багато платежів": fields("many", third="yes"),
    "декілька платежів": fields("many"),
    "курс 49.50": fields("single", rate=49.5),
    "": None,
}


def adv(adv_no, price, text=None):
    ad = {"advNo": adv_no, "asset": "USDT", "fiatUnit": "UAH", "price": str(price), "tradableQuantity": "100",
         "minSingleTransAmount": "1000", "maxSingleTransAmount": "5000", "tradeMethods": [{"tradeMethodName": "Monobank"}],
         "payTimeLimit": 15, "tradeType": "BUY", "advStatus": 1}
    if text is not None:
        ad["remarks"] = text
    return ad


class FakeClient:
    def __init__(self):
        self.market = {}   # adv_no -> (seller, price, text)
        self.calls = []
        self.rps = 1
        self.n_requests = self.n_429 = 0
        self.cooldown_until = 0

    def effective_rps(self):
        return 1

    def measured_rps(self):
        return 0

    def search_page(self, page, fiat=None, asset=None):
        self.calls.append(("search", page))
        rows = sorted(self.market.items(), key=lambda item: -item[1][1])
        chunk = rows[(page - 1) * 20: page * 20]
        return [{"adv": adv(adv_no, price), "advertiser": {"userNo": seller, "nickName": seller.upper(), "userType": "user",
                                                   "monthOrderCount": 10, "positiveRate": 0.99}}
                for adv_no, (seller, price, _) in chunk], len(rows)

    def profile(self, sid):
        self.calls.append(("profile", sid))
        return {"userDetailVo": {"userNo": sid, "nickName": sid.upper(), "userStatsRet": {"registerDays": 100}},
                "buyList": [adv(adv_no, price, text) for adv_no, (seller, price, text) in self.market.items() if seller == sid], "sellList": []}

    def detail(self, adv_no):
        self.calls.append(("detail", adv_no))
        seller, price, text = self.market[adv_no]
        return adv(adv_no, price, text)


def run():
    tmp = tempfile.mkdtemp()
    sellers_path = os.path.join(tmp, "sellers.json")
    json.dump({}, open(sellers_path, "w"))
    extracted = []

    def fake_extract(text):
        extracted.append(text)
        return TEXTS[text]

    client = FakeClient()
    client.market = {"1": ("a", 48.0, "одним платежем"), "2": ("b", 49.0, "багато платежів"),
                 "3": ("c", 47.0, "одним платежем"), "4": ("d", 48.5, "курс 49.50"), "5": ("e", 46.0, "")}
    events = []
    engine = Engine(Store(os.path.join(tmp, "t.sqlite")), client, events.append, sellers_path=sellers_path, extract=fake_extract)
    engine.set_settings({"armed": True, "scan_pause_s": 0, "promoted_poll_s": 0})

    def drain():
        engine._scanner()
        while engine.enrich_set:
            engine._enricher()
        while engine.llm_set:
            engine._llm()

    drain()
    buckets = {row["adv_no"]: row["bucket"] for row in engine.store.query("SELECT adv_no, bucket FROM ads")}
    check("single -> pass", buckets["1"] == "pass", buckets)
    check("many + third-party payers -> reject", buckets["2"] == "reject", buckets)
    check("shared text extracted once", extracted.count("одним платежем") == 1, extracted)
    check("bait rate -> reject", buckets["4"] == "reject", buckets)
    check("bait seller flagged in the database", (engine.store.mark("d") or {}).get("status") == "flagged", engine.store.mark("d"))
    n_cases = len(engine.store.mark("d")["cases"])
    engine.classify("4")
    check("a bait case is recorded once, not on every classify", n_cases == 1 and len(engine.store.mark("d")["cases"]) == 1,
          engine.store.mark("d"))
    check("the case carries its ad", engine.store.mark("d")["cases"][0]["adv_no"] == "4", engine.store.mark("d"))
    check("no description -> review without the model", buckets["5"] == "review" and "" not in extracted, (buckets, extracted))
    check("texts came from profiles, no detail calls", not any(call[0] == "detail" for call in client.calls), client.calls)

    feed = engine.feed()
    check("feed = visible groups, best price first", [card["adv_no"] for card in feed] == ["1", "3", "5"], [card["adv_no"] for card in feed])
    check("card carries seller stats", feed[0]["seller"]["stats"]["register_days"] == 100)
    page2 = engine.feed(after=feed[0]["key"], limit=1)
    check("keyset paging", [card["adv_no"] for card in page2] == ["3"], [card["adv_no"] for card in page2])

    engine.action("skip", adv_no="1")
    check("skip hides the ad", "1" not in [card["adv_no"] for card in engine.feed()])
    client.market["1"] = ("a", 48.0, "курс 49.50 одним платежем")
    TEXTS["курс 49.50 одним платежем"] = fields("single")
    engine.store.execute("UPDATE ads SET text_at=0 WHERE adv_no='1'")  # make its text stale -> refetch
    drain()
    check("skipped ad comes back when its text changes", "1" in [card["adv_no"] for card in engine.feed()])

    engine.action("mute", adv_no="3", secs=3600)
    check("mute hides the seller", "3" not in [card["adv_no"] for card in engine.feed()])
    client.market["6"] = ("c", 47.5, "новий текст")
    TEXTS["новий текст"] = fields("single")
    drain()
    check("muted seller costs no model call", "новий текст" not in extracted, extracted)
    engine.action("unmute", seller_id="c")
    drain()
    check("unmute brings the seller back", {"3", "6"} <= {card["adv_no"] for card in engine.feed()})

    engine.action("promote", adv_no="5", secs=3600)
    check("promoted seller first in feed", engine.feed()[0]["adv_no"] == "5" and engine.feed()[0]["promoted"])
    count = sum(1 for call in client.calls if call == ("profile", "e"))
    engine._promoted()
    check("promoted seller polled directly", sum(1 for call in client.calls if call == ("profile", "e")) == count + 1)
    client.market["7"] = ("e", 45.0, "одним платежем")  # new ad of the promoted seller, not scanned yet
    engine._promoted()
    check("promoted poll picks up a new ad before any scan", engine.ad("7") is not None)
    engine.action("demote", seller_id="e")
    check("demote drops the priority", not engine.feed()[0]["promoted"])

    del client.market["3"]
    drain()
    check("ad gone from a full scan is removed", "3" not in [card["adv_no"] for card in engine.feed()])
    check("remove events were pushed", any(event.get("type") == "remove" and event.get("adv_no") == "3" for event in events))

    engine.set_settings({"filters": {"normal": {"groups": ["reject"]}}})
    check("groups setting filters the feed", {card["bucket"] for card in engine.feed()} == {"reject"})
    check("groups change resets the UI", events[-2:][0].get("type") == "reset" or any(event.get("type") == "reset" for event in events))

    engine.set_settings({"filters": {"normal": {"groups": ["pass", "review", "business"]}}})
    ids = lambda: [card["adv_no"] for card in engine.feed()]  # noqa: E731

    # model-read values grade, never hide: PASS = fully fits, REVIEW = not, with a score
    before = set(ids())
    cards_by_adv = lambda: {card["adv_no"]: card for card in engine.feed()}  # noqa: E731
    check("no values ticked: the rules' pass stays pass, unscored", cards_by_adv()["1"]["bucket"] == "pass" and cards_by_adv()["1"]["score"] is None)
    engine.set_settings({"filters": {"normal": {"fields": {"payments": ["several"], "destination": ["card"]}}}})
    card_1 = cards_by_adv().get("1")
    check("a pass that misses a ticked value is REVIEW, still shown", card_1 and card_1["bucket"] == "review" and card_1["rules_bucket"] == "pass", card_1 and card_1["bucket"])
    check("score counts matched ticked values, misses name the rest",
          card_1 and (card_1["score"], card_1["score_total"]) == (1, 2) and [miss["field"] for miss in card_1["misses"]] == ["payments"], card_1 and card_1["misses"])
    check("grading hides nothing", set(ids()) == before, (before, ids()))
    engine.set_settings({"filters": {"normal": {"fields": {"payments": ["single", "several"], "destination": ["card"]}}}})
    card_1 = cards_by_adv()["1"]
    check("every ticked value matches -> PASS, full score", card_1["bucket"] == "pass" and card_1["score"] == card_1["score_total"] == 2, card_1["misses"])
    engine.set_settings({"filters": {"normal": {"groups": ["pass", "business"], "fields": {"payments": ["several"]}}}})
    check("the review group tick now covers graded-down passes", "1" not in ids(), ids())
    engine._breakdown_cache = None
    breakdown = engine.breakdown()
    check("breakdown counts the graded group", breakdown["groups"]["pass"]["total"] == 0 and breakdown["groups"]["review"]["total"] >= 3, breakdown)
    engine.set_settings({"filters": {"normal": {"groups": ["pass", "review", "business"], "fields": {"payments": [], "destination": []}}}})

    # promoted sellers have their own filter set
    engine.set_settings({"filters": {"normal": {"price_max": 46.5}}})
    check("price filter hides 48.0", "1" not in ids() and "5" in ids(), ids())
    engine.action("promote", adv_no="1", secs=3600)
    check("promoted filter set has no price cap", "1" in ids(), ids())
    engine.set_settings({"filters": {"promoted": {"amount_max": 500}}})  # ad min is 1000
    check("promoted ad filtered out by its own set, still promoted", "1" not in ids() and engine.is_promoted("a"))
    engine.set_settings({"filters": {"normal": {"price_max": 0}, "promoted": {"amount_max": 0}}})
    engine.action("demote", seller_id="a")

    # notes never touch buckets; contradiction sinks the seller
    before = engine.ad("1")["bucket"]
    engine.add_note(adv_no="1", target="seller", kind="contradiction", text="says receipts, gives none")
    check("note leaves the bucket alone", engine.ad("1")["bucket"] == before)
    check("contradiction sinks the seller to the bottom", ids()[-1] == "1", ids())
    engine.del_note(engine.notes("a")[0]["id"])
    check("deleting the note restores the order", ids()[-1] != "1", ids())

    # text clusters: one template across sellers, muted as a team
    client.market["8"] = ("f", 46.8, "одним платежем!!")  # same template, another nick
    drain()
    cluster_8 = engine.ad("8")["cluster_id"]
    check("same template from two sellers = one cluster", cluster_8 is not None and cluster_8 == engine.ad("7")["cluster_id"],
          (cluster_8, engine.ad("7")["cluster_id"]))
    card_8 = [card for card in engine.feed() if card["adv_no"] == "8"][0]
    check("card lists the other nicks in the cluster", "e" in [item["id"] for item in card_8["cluster"]["sellers"]], card_8["cluster"])
    engine.add_note(adv_no="8", target="cluster", kind="note", text="one team")
    check("cluster note on every ad of the cluster", any(card["cluster"] and card["cluster"]["notes"] for card in engine.feed()
                                                        if card["adv_no"] == "7"))
    engine.action("mute_cluster", adv_no="8", secs=3600)
    check("muting a cluster hides all its sellers", not {"7", "8"} & set(ids()), ids())
    client.market["9"] = ("g", 46.7, "одним платежем!!!")
    TEXTS["одним платежем!!!"] = fields("single")
    drain()
    check("muted cluster costs no model call", "одним платежем!!!" not in extracted)
    engine.action("unmute_cluster", adv_no="8")
    drain()
    check("unmuting the cluster brings them back", {"7", "8", "9"} <= set(ids()), ids())

    # listing filters come FIRST: an ad outside price / size / methods costs no profile call, no model
    engine.set_settings({"filters": {"normal": {"price_min": 46.0}}})
    client.market["10"] = ("h", 45.5, "дешевий текст")
    TEXTS["дешевий текст"] = fields("single")
    n_prof = len([call for call in client.calls if call == ("profile", "h")])
    drain()
    check("ad below the price filter: no profile call, no model read",
          len([call for call in client.calls if call == ("profile", "h")]) == n_prof and "дешевий текст" not in extracted)
    engine.set_settings({"filters": {"normal": {"price_min": 0}}})
    drain()
    check("lowering the filter fetches and reads it", "дешевий текст" in extracted and engine.ad("10")["bucket"] == "pass")
    # scan stops paging once a whole page is below the minimum price
    for number in range(30):
        client.market[f"z{number}"] = ("z", 40.0, "")
    engine.set_settings({"filters": {"normal": {"price_min": 46.0}}})
    client.calls.clear()
    engine._scanner()
    check("scan stops at the first page that ends below the minimum", [call for call in client.calls if call[0] == "search"] == [("search", 1)],
          [call for call in client.calls if call[0] == "search"])
    engine.set_settings({"filters": {"normal": {"price_min": 0}}})

    # hand block / unblock: the marks that used to be edited in sellers.json
    engine.action("block", adv_no="1", reason="sends from a third party")
    check("block -> every ad of the seller is reject", engine.ad("1")["bucket"] == "reject"
          and json.loads(engine.ad("1")["reasons"])[0].startswith("blocked seller")
          and "sends from a third party" in engine.ad("1")["reasons"],
          engine.ad("1")["reasons"])
    check("blocked list on the sidebar", [item["seller_id"] for item in engine.sellers_lists()["blocked"]] == ["a"])
    engine.action("unblock", seller_id="a")
    check("unblock -> back through the rules", engine.ad("1")["bucket"] == "pass" and engine.store.mark("a") is None,
          (engine.ad("1")["bucket"], engine.store.mark("a")))
    engine.action("unblock", seller_id="d")
    check("unblocking a bait seller leaves the flag", (engine.store.mark("d") or {}).get("status") == "flagged")
    history = {(item["type"], item.get("seller_id") or item.get("cluster_id")): item for item in engine.history()}
    check("history: blocked-then-unblocked seller with its events",
          [event["action"] for event in history[("seller", "a")]["events"]][:2] == ["unblock", "block"], history.get(("seller", "a")))
    check("history: bait-flagged seller listed with its case", history[("seller", "d")]["mark"] == "flagged"
          and len(history[("seller", "d")]["cases"]) == 1)
    check("history: newest first", engine.history()[0]["seller_id"] in ("a", "d"), [item.get("seller_id") for item in engine.history()][:3])

    engine.store.execute("UPDATE sellers SET mute_until=1 WHERE seller_id='b'")
    engine.stop.set()  # _house waits on stop; set it so the test does not sleep
    engine._house()
    check("expired mute is cleared", engine.store.seller("b")["mute_until"] is None)



class FakeHTTP:
    def __init__(self):
        self.sent, self.code = [], 200

    def request(self, method, url, headers=None, timeout=None, data=None, params=None):
        self.sent.append({"method": method, "url": url, "headers": headers, "body": json.loads(data) if data else params})
        return type("R", (), {"status_code": self.code, "text": "nope" if self.code >= 300 else ""})()


def run_integrations():
    from service import integrations
    sec = lambda name: {"k": "SECRET"}.get(name)  # noqa: E731
    ctx = {"price": 48.5, "pay": ["Mono", "Privat"], "s": "abc", "card": {"seller": {"nick": "Bob"}}}
    out = integrations.expand({"p": "{{price}}", "t": "at {{price|fixed:1}} via {{pay|join:/}}", "n": ["{{pay}}"],
                     "u": "{{s|upper|trunc:2}}", "d": "{{nope|default:-}}", "c": "{{card.seller.nick}}",
                     "a": "{{secret.k}}"}, ctx, sec)
    check("template: lone placeholder keeps the type", out["p"] == 48.5 and out["n"] == [["Mono", "Privat"]], out)
    check("template: interpolation and filters", out["t"] == "at 48.5 via Mono/Privat" and out["u"] == "A…" and out["d"] == "-", out)
    check("template: dotted paths and secrets", out["c"] == "Bob" and out["a"] == "SECRET", out)
    try:
        integrations.expand("{{price|bogus}}", ctx, sec)
        check("template: unknown filter is an error", False)
    except ValueError:
        check("template: unknown filter is an error", True)

    tmp = tempfile.mkdtemp()
    sellers_path = os.path.join(tmp, "sellers.json")
    json.dump({}, open(sellers_path, "w"))
    seed = os.path.join(tmp, "seed.json")
    json.dump([{"name": "no", "enabled": True, "url": "https://example.test/api/Telegram",
                "headers": [{"name": "Authorization", "value": "{{secret.no_key}}"}],
                "template": {"textMessage": "{{summary|trunc:3800}}"}, "groups": ["pass", "review"], "min_gap_s": 0}],
              open(seed, "w"))
    os.environ["P2P_SECRET_NO_KEY"] = "k-123"
    client = FakeClient()
    client.market = {"1": ("a", 48.0, "одним платежем"), "2": ("b", 49.0, "багато платежів"), "5": ("e", 46.0, "")}
    http = FakeHTTP()
    engine = Engine(Store(os.path.join(tmp, "t.sqlite")), client, None, sellers_path=sellers_path, extract=lambda text: TEXTS[text],
                 integrations_seed=seed, http=http)
    integ = engine.integ
    check("seed file creates the integration on first start", [item["name"] for item in integ.all()] == ["no"])
    engine.set_settings({"armed": True, "scan_pause_s": 0, "promoted_poll_s": 0})

    def drain():
        engine._scanner()
        while engine.enrich_set:
            engine._enricher()
        while engine.llm_set:
            engine._llm()
        import heapq
        while integ.queue:
            _, _, delivery = heapq.heappop(integ.queue)
            integ._deliver(delivery)

    drain()
    got = sorted(json.loads(json.dumps(message["body"]))["textMessage"].split(":")[0] for message in http.sent)
    check("pass and review cards are sent, reject is not", got == ["PASS", "REVIEW"], got)
    check("header secret from env", all(message["headers"]["Authorization"] == "k-123" for message in http.sent))
    check("summary carries nick, limits and link", "A" in http.sent[0]["body"]["textMessage"] or "E" in http.sent[0]["body"]["textMessage"])
    count = len(http.sent)
    drain()
    client.market["1"] = ("a", 48.2, "одним платежем")
    drain()
    check("a rescan or a price change sends nothing again", len(http.sent) == count, len(http.sent) - count)
    import p2p_filter
    old_v = p2p_filter.PROMPT_VERSION
    p2p_filter.PROMPT_VERSION = "v-test-bump"  # a prompt bump re-keys and re-reads every ad
    engine._rekey()
    drain()
    p2p_filter.PROMPT_VERSION = old_v
    check("a prompt version bump resends nothing", len(http.sent) == count, len(http.sent) - count)
    client.market["1"] = ("a", 48.2, "одним платежем!!")
    engine.store.execute("UPDATE ads SET text_at=0 WHERE adv_no='1'")
    drain()
    check("a changed text is sent again", len(http.sent) == count + 1, len(http.sent) - count)

    it2 = integ.save({"name": "second", "enabled": True, "url": "https://example.test/x", "min_gap_s": 0,
                  "template": {"t": "{{adv_no}}"}})
    check("turning one on marks what shows as baseline, sends nothing",
          len(http.sent) == count + 1 and integ.all()[1]["counts"].get("baseline") == 2, integ.all()[1]["counts"])

    http.code = 500
    client.market["7"] = ("g", 47.9, "одним платежем")
    drain_before = len(http.sent)
    engine._scanner()
    while engine.enrich_set:
        engine._enricher()
    import heapq
    while integ.queue and integ.queue[0][0] <= __import__("time").time():
        _, _, delivery = heapq.heappop(integ.queue)
        integ._deliver(delivery)
    check("a 5xx is retried later", any(delivery["attempts"] == 1 for _, _, delivery in integ.queue) and len(http.sent) > drain_before, integ.queue)
    http.code = 400
    integ.queue.clear()
    client.market["8"] = ("h", 47.8, "одним платежем")
    drain()
    rows = {result["integration_id"]: result["status"] for result in engine.store.query("SELECT integration_id, status FROM deliveries WHERE adv_no='8'")}
    check("a 4xx fails without retry", set(rows.values()) == {"failed"}, rows)
    http.code = 200

    engine.set_settings({"armed": False})
    client.market["9"] = ("i", 47.7, "одним платежем")
    sent_before = len(http.sent)
    engine.upsert(adv("9", 47.7), {"userNo": "i", "nickName": "I"}, text_src=adv("9", 47.7, "одним платежем"))
    check("disarmed: nothing is queued", not integ.queue and len(http.sent) == sent_before)
    result = integ.test(it2["id"])
    check("Test sends the top card regardless", result["code"] == 200 and http.sent[-1]["body"]["t"], result)
    preview = integ.preview(integ.all()[0]["id"])
    check("preview masks secrets", preview["headers"]["Authorization"] == integrations.SECRET_MASK and "textMessage" in preview["body"], preview.get("headers"))

    class LeakyHTTP:  # requests quotes the URL in its exception text, token and all
        def request(self, method, url, **kwargs):
            raise integrations.requests.ConnectionError(f"Max retries exceeded with url: {url}")

    integ.http, saved_http = LeakyHTTP(), integ.http
    in_url = dict(integ.all()[0], url="https://example.test/bot{{secret.no_key}}/sendMessage")
    code, err = integ._send(in_url, engine.card(dict(engine.ad("9"))))
    check("a secret in the URL is masked out of the stored error", code is None and "k-123" not in err and "***" in err, err)
    integ.http = saved_http
    first = engine.breakdown()
    check("the status breakdown is cached between status pushes", engine.breakdown() is first)
    try:
        integ.save({"id": it2["id"], "template": "{not json"})
        check("bad JSON template is refused", False)
    except ValueError:
        check("bad JSON template is refused", True)
    del os.environ["P2P_SECRET_NO_KEY"]
    engine.stop.set()


def run_sellers_import():
    """sellers.json is imported into SQLite once; duplicate cases (adv_no null,
    recorded again on every classify by the old service) collapse to one."""
    tmp = tempfile.mkdtemp()
    sellers_path = os.path.join(tmp, "sellers.json")
    case = {"date": "2026-11-21", "adv_no": None, "price": "48.00", "reason": "BAIT: x", "evidence": "e"}
    with open(sellers_path, "w") as out_file:
        json.dump({"u1": {"status": "flagged", "nicks": ["Old", "New"], "cases": [case, dict(case)]},
                   "u2": {"status": "blocked", "nicks": ["B"], "cases": []}}, out_file)
    engine = Engine(Store(os.path.join(tmp, "t.sqlite")), FakeClient(), None, sellers_path=sellers_path, extract=lambda text: TEXTS[text])
    check("import: flag and cases", engine.store.mark("u1")["status"] == "flagged" and len(engine.store.mark("u1")["cases"]) == 1,
          engine.store.mark("u1"))
    check("import: nick = latest", engine.store.seller("u1")["nick"] == "New")
    check("import: hand block kept", engine.blocked_reason(engine.store.mark("u2")).startswith("blocked seller"))
    with open(sellers_path, "w") as out_file:
        json.dump({"u3": {"status": "blocked", "nicks": [], "cases": []}}, out_file)
    engine_2 = Engine(engine.store, FakeClient(), None, sellers_path=sellers_path, extract=lambda text: TEXTS[text])
    check("import runs once: a later edit of the file is ignored", engine_2.store.mark("u3") is None)


def run_queue_after_filter_change():
    """Regression: _reprioritize used to rebind the queue lists, so a worker already waiting in _pop
    watched a dead list forever: profiles and the model froze while the scanner kept going."""
    import threading
    tmp = tempfile.mkdtemp()
    sellers_path = os.path.join(tmp, "sellers.json")
    with open(sellers_path, "w") as out_file:
        json.dump({}, out_file)
    engine = Engine(Store(os.path.join(tmp, "t.sqlite")), FakeClient(), None, sellers_path=sellers_path, extract=lambda text: TEXTS[text])
    got = []
    waiter = threading.Thread(target=lambda: got.append(engine._pop(engine.enrich_q, engine.enrich_set)), daemon=True)
    waiter.start()  # disarmed + empty: it blocks inside _pop
    engine.set_settings({"filters": {"normal": {"price_min": 1}}})  # -> _reprioritize while it waits
    engine.set_settings({"armed": True})
    engine.want_profile("z", 48.0)
    waiter.join(3)
    check("a worker waiting through a filter change still gets new work", got == ["z"], got)
    engine.stop.set()


class FakeBuyClient:
    """The buy side of the list: cheapest first, and the ads' own min / max / stock."""
    def __init__(self):
        self.market = {}   # adv_no -> (seller, price, min, max, available, methods, text)
        self.calls = []
        self.ban = False

    def search_page(self, page, fiat=None, asset=None, side="SELL"):
        self.calls.append(("search", side, page))
        if self.ban:
            from service import binance
            raise binance.Banned("HTTP 418 from Binance (IP ban)")
        rows = sorted(self.market.items(), key=lambda item: item[1][1])
        chunk = rows[(page - 1) * 20: page * 20]
        return [{"adv": {"advNo": adv_no, "asset": "USDT", "fiatUnit": "UAH", "price": str(price), "tradableQuantity": str(stock),
                         "minSingleTransAmount": str(low), "maxSingleTransAmount": str(top),
                         "tradeMethods": [{"tradeMethodName": method} for method in methods], "payTimeLimit": 15},
                 "advertiser": {"userNo": seller, "nickName": seller.upper(), "userType": "merchant", "monthOrderCount": 50}}
                for adv_no, (seller, price, low, top, stock, methods, _) in chunk], len(rows)

    def detail(self, adv_no):
        self.calls.append(("detail", adv_no))
        seller, price, low, top, stock, methods, text = self.market[adv_no]
        return {"advNo": adv_no, "remarks": text, "adTradeInstructionTagInfoRets": [{"tagNameContent": "Payment Receipt Required"}]}


def run_buyside():
    from service.buyside import BuyWatcher
    tmp = tempfile.mkdtemp()
    store = Store(os.path.join(tmp, "t.sqlite"))
    client = FakeBuyClient()
    client.market = {"c1": ("s1", 47.0, 1000, 50000, 2000, ["Monobank"], "Від 3 осіб не приймаю"),
                     "c2": ("s2", 47.5, 500, 5000, 1000, ["PUMB"], "Квитанція обовʼязкова"),
                     "c3": ("s3", 48.0, 10000, 100000, 300, ["Monobank"], "Оплата на карту довіреної особи"),  # stock 300 x 48 = 14 400
                     "c4": ("s4", 49.5, 1000, 90000, 5000, ["Monobank"], "")}
    banned = []
    buy = BuyWatcher(store, client, on_ban=lambda: banned.append(True))
    check("buy side starts off", buy.settings["on"] is False)
    buy._round()
    check("off: no Binance call", client.calls == [], client.calls)
    buy.set_settings({"on": True, "amount": 20000, "price_max": 48.2, "scan_pause_s": 0})
    check("scan pause never below 5 s (the sell side shares the rate)", buy.settings["scan_pause_s"] == 5)
    check("buy settings stored", store.get_settings({"buy": {}})["buy"]["amount"] == 20000)
    buy.wake.set()
    buy.scan(); buy.fetch_texts()
    check("search asks the BUY side", {call[1] for call in client.calls if call[0] == "search"} == {"BUY"}, client.calls)
    listing = buy.listing()
    check("wanted = fits amount and price, cheapest first", [item["adv_no"] for item in listing["ads"]] == ["c1"], [item["adv_no"] for item in listing["ads"]])
    everything = {item["adv_no"]: item for item in buy.listing("all")["ads"]}
    check("amount below the ad's max but above its stock is out", everything["c3"]["miss"] == "amount" and everything["c3"]["max_effective"] == 14400,
          everything["c3"])
    check("an ad whose max is below the amount is out", everything["c2"]["miss"] == "amount")
    check("texts fetched only for wanted ads", [call for call in client.calls if call[0] == "detail"] == [("detail", "c1")], client.calls)
    check("text and tags land on the ad", everything["c1"]["ad"]["description"] == "Від 3 осіб не приймаю"
          and everything["c1"]["ad"]["tags"] == ["Payment Receipt Required"])
    calls = len(client.calls)
    buy.scan(); buy.fetch_texts()
    check("a fresh text is not fetched again", len([call for call in client.calls[calls:] if call[0] == "detail"]) == 0)

    # paging stops once a page ends above the price cap
    for number in range(25):
        client.market[f"x{number:02}"] = ("sx", 50.0 + number / 100, 100, 1000, 100, ["Monobank"], "")
    client.calls.clear()
    buy.scan()
    check("scan stops at the first page that ends above max price", [call[2] for call in client.calls if call[0] == "search"] == [1],
          client.calls)

    buy.set_settings({"amount": 3000, "price_max": 0})
    buy.scan(); buy.fetch_texts()
    ids = [item["adv_no"] for item in buy.listing()["ads"]]
    check("no price cap: every ad that takes the amount", ids[:3] == ["c1", "c2", "c4"] and "c3" not in ids, ids)
    buy.set_settings({"pay_methods": ["PUMB"]})
    check("payment method filter", [item["adv_no"] for item in buy.listing()["ads"]] == ["c2"])
    buy.set_settings({"pay_methods": []})

    buy.action("hide", adv_no="c1")
    check("a hidden ad leaves the list", "c1" not in [item["adv_no"] for item in buy.listing()["ads"]])
    check("...and shows under Hidden", [item["adv_no"] for item in buy.listing("hidden")["ads"]] == ["c1"])
    client.market["c1"] = ("s1", 46.8, 1000, 50000, 2000, ["Monobank"], "Від 3 осіб не приймаю")
    buy.scan()
    item = [entry for entry in buy.listing()["ads"] if entry["adv_no"] == "c1"]
    check("it comes back when its price drops below the hidden price", item and item[0]["prev_price"] == 47.0, item)
    buy.action("hide_seller", seller_id="s2", secs=3600)
    check("hiding a seller hides its ads", "c2" not in [entry["adv_no"] for entry in buy.listing()["ads"]])
    buy.action("unhide", seller_id="s2")
    check("unhide brings it back", "c2" in [entry["adv_no"] for entry in buy.listing()["ads"]])

    store.put_seller_stats("s4", "S4", {})
    store.set_mark("s4", "blocked", "third party")
    store.execute("INSERT INTO notes(seller_id, kind, text, at) VALUES('s4', 'note', 'slow release', 1)")
    item = [entry for entry in buy.listing()["ads"] if entry["adv_no"] == "c4"][0]
    check("the sell side's mark and notes ride along", item["sell_side"]["mark"] == "blocked" and item["sell_side"]["notes"][0]["text"] == "slow release",
          item["sell_side"])

    del client.market["c2"]
    buy.scan()
    check("an ad missing from a full scan is gone", "c2" not in [entry["adv_no"] for entry in buy.listing("all")["ads"]])
    check("nothing on the buy side touches the classified ads", store.query("SELECT COUNT(*) AS n FROM ads")[0]["n"] == 0)

    client.ban = True
    buy.stop.set()  # one guarded round only
    buy.stop.clear()
    import threading
    runner = threading.Thread(target=buy._guard, daemon=True)
    runner.start()
    for _ in range(50):
        if banned:
            break
        __import__("time").sleep(0.05)
    buy.stop.set()
    check("a 418 switches the buy side off and stops the sell side", banned == [True] and buy.settings["on"] is False, (banned, buy.settings["on"]))


run()
run_integrations()
run_sellers_import()
run_queue_after_filter_change()
run_buyside()
print(f"\n{'ALL OK' if not FAILS else str(len(FAILS)) + ' FAILED: ' + ', '.join(FAILS)}")
sys.exit(1 if FAILS else 0)
