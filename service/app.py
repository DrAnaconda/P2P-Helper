"""HTTP + websocket front of the engine.

  GET  /                  the UI (static/index.html)
  WS   /ws                push: status every second, card / remove / reset / settings / sellers
  GET  /api/feed?after=   one page of the review column (keyset cursor = a card's `key`, JSON)
  GET  /api/settings      POST /api/settings {partial}
  POST /api/action        {kind: skip|mute|unmute|promote|demote, adv_no?, seller_id?, secs?}
  GET  /api/sellers       promoted + muted lists
  POST /api/action        ... kind mute_cluster|unmute_cluster with cluster_id or adv_no
  POST /api/note          {adv_no, target: seller|cluster, kind: note|contradiction, text}
  DELETE /api/note/{id}
  GET  /api/meta          filter choices: payment methods on alive ads, field values
  GET  /api/seller_texts?seller_id=   every description that seller has shown, with its cluster
  GET  /integrations      the integrations page (static/integrations.html)
  GET  /api/integrations  list (with counts, which secrets resolve); POST {integration} creates/updates
  DELETE /api/integrations/{id}
  POST /api/integrations/preview {id?, ...unsaved edits}   template expanded on the top card, secrets masked
  POST /api/integrations/{id}/test   send the top card now
  GET  /api/integrations/{id}/deliveries
  GET  /api/secrets       names only; POST {name, value} sets (empty value clears). Values never go out.
  GET  /buy               the buy-side page (static/buy.html): ads where you buy the asset, no model
  GET  /api/buy?show=wanted|hidden|all    cheapest first, with counts, settings and scan status
  POST /api/buy/settings  {partial}: on, amount, price_max, pay_methods, scan_pause_s, text_refresh_min
  POST /api/buy/action    {kind: hide|hide_seller|unhide, adv_no?, seller_id?, secs?}

Auth: if P2P_TOKEN is set, every call needs ?token=<it> (the UI keeps it from its own URL).
Engine threads call `emit` from outside the event loop; it hops onto the loop thread-safely.
"""
import asyncio
import json
import os
import time

from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse

import p2p_filter

from . import binance
from .buyside import BuyWatcher
from .engine import Engine
from .store import Store

DATA = os.environ.get("P2P_DATA", "/data")
TOKEN = os.environ.get("P2P_TOKEN", "")
STATIC = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")

app = FastAPI(title="p2p-watch")
clients = set()
loop = None
engine = None
buy = None


def emit(msg):
    if loop is None or not clients:
        return
    text = json.dumps(msg, ensure_ascii=False)
    for socket in list(clients):
        asyncio.run_coroutine_threadsafe(_send(socket, text), loop)


async def _send(socket, text):
    try:
        await socket.send_text(text)
    except Exception:  # noqa: BLE001 - a closed tab
        clients.discard(socket)


def _auth(token):
    if TOKEN and token != TOKEN:
        raise HTTPException(401, "bad token")


@app.on_event("startup")
async def startup():
    global loop, engine, buy
    loop = asyncio.get_running_loop()
    os.makedirs(DATA, exist_ok=True)
    store = Store(os.path.join(DATA, "p2p.sqlite"))
    seed = os.environ.get("P2P_SEED_CACHE", os.path.join(DATA, "extract.json"))
    if os.path.exists(seed):
        count = store.import_extractions(p2p_filter.load_json(seed, {}))
        if count:
            print(f"seeded {count} cached extractions from {seed}", flush=True)
    # imported into SQLite once (Engine._import_sellers), then never read again: the copy in the
    # volume if an older version made one (it holds the cases recorded live), else the repo's
    sellers = os.path.join(DATA, "sellers.json")
    if not os.path.exists(sellers):
        sellers = p2p_filter.SELLERS_PATH
    # first start only: the integrations in the repo's seed file (a Telegram Bot API service), off until its key is set
    seed = os.environ.get("P2P_INTEGRATIONS_SEED", os.path.join(os.path.dirname(STATIC), "..", "integrations.seed.json"))
    engine = Engine(store, binance.Client(), emit, sellers_path=sellers, data_dir=DATA, integrations_seed=seed)
    engine.start()
    # one client for both sides, so every Binance call shares one rate and one 429 cooldown
    buy = BuyWatcher(store, engine.client, on_ban=lambda: engine.set_settings({"armed": False}))
    engine.on_ban = lambda: buy.set_settings({"on": False})
    buy.start()
    asyncio.create_task(_status_loop())


async def _status_loop():
    while True:
        await asyncio.sleep(1)
        if clients:
            emit({"type": "status", "status": await asyncio.to_thread(engine.status)})


@app.get("/")
async def index(token: str = ""):
    _auth(token)
    # no-cache: a rebuilt image must show up on a plain reload (Chromium kept serving the old page)
    return FileResponse(os.path.join(STATIC, "index.html"), headers={"Cache-Control": "no-cache"})


@app.get("/api/feed")
async def feed(after: str = "", limit: int = 30, token: str = ""):
    _auth(token)
    current = json.loads(after) if after else None
    cards = await asyncio.to_thread(engine.feed, current, min(max(limit, 1), 100))
    return {"cards": cards, "end": len(cards) < limit}


@app.get("/api/settings")
async def get_settings(token: str = ""):
    _auth(token)
    return engine.settings


@app.post("/api/settings")
async def post_settings(req: Request, token: str = ""):
    _auth(token)
    changed = await asyncio.to_thread(engine.set_settings, await req.json())
    return {"settings": engine.settings, "changed": changed}


@app.post("/api/action")
async def action(req: Request, token: str = ""):
    _auth(token)
    body = await req.json()
    try:
        await asyncio.to_thread(engine.action, body.get("kind"), body.get("adv_no"), body.get("seller_id"), body.get("secs"),
                                body.get("cluster_id"), body.get("reason"))
    except ValueError as error:
        return JSONResponse({"error": str(error)}, 400)
    return {"ok": True}


@app.post("/api/note")
async def add_note(req: Request, token: str = ""):
    _auth(token)
    body = await req.json()
    try:
        await asyncio.to_thread(engine.add_note, body.get("adv_no"), body.get("target", "seller"), body.get("kind", "note"),
                                body.get("text", ""), body.get("seller_id"), body.get("cluster_id"))
    except ValueError as error:
        return JSONResponse({"error": str(error)}, 400)
    return {"ok": True}


@app.delete("/api/note/{note_id}")
async def del_note(note_id: int, token: str = ""):
    _auth(token)
    try:
        await asyncio.to_thread(engine.del_note, note_id)
    except ValueError as error:
        return JSONResponse({"error": str(error)}, 400)
    return {"ok": True}


@app.get("/api/meta")
async def meta(token: str = ""):
    """Filter choices: payment methods on alive ads, and the model-read values the filters can tick."""
    _auth(token)
    from .engine import FIELD_FILTERS
    return {"pay_methods": await asyncio.to_thread(engine.pay_methods), "fields": FIELD_FILTERS,
            "market": {"asset": p2p_filter.ASSET, "fiat": p2p_filter.FIAT}}


@app.get("/api/seller_texts")
async def seller_texts(seller_id: str, token: str = ""):
    _auth(token)
    return await asyncio.to_thread(engine.clusters.seller_history, seller_id)


@app.get("/api/sellers")
async def sellers_lists(token: str = ""):
    _auth(token)
    return engine.sellers_lists()


@app.get("/api/history")
async def history(token: str = ""):
    _auth(token)
    return await asyncio.to_thread(engine.history)


@app.get("/integrations")
async def integrations_page(token: str = ""):
    _auth(token)
    return FileResponse(os.path.join(STATIC, "integrations.html"), headers={"Cache-Control": "no-cache"})


@app.get("/api/integrations")
async def integrations_list(token: str = ""):
    _auth(token)
    return {"integrations": await asyncio.to_thread(engine.integ.all), "stat": engine.integ.stat}


@app.post("/api/integrations")
async def integrations_save(req: Request, token: str = ""):
    _auth(token)
    try:
        return await asyncio.to_thread(engine.integ.save, await req.json())
    except (ValueError, TypeError, KeyError) as error:
        return JSONResponse({"error": str(error)}, 400)


@app.delete("/api/integrations/{iid}")
async def integrations_delete(iid: int, token: str = ""):
    _auth(token)
    await asyncio.to_thread(engine.integ.delete, iid)
    return {"ok": True}


@app.post("/api/integrations/preview")
async def integrations_preview(req: Request, token: str = ""):
    _auth(token)
    body = await req.json()
    return await asyncio.to_thread(engine.integ.preview, body.pop("id", None), body)


@app.post("/api/integrations/{iid}/test")
async def integrations_test(iid: int, token: str = ""):
    _auth(token)
    if not engine.integ.get(iid):
        raise HTTPException(404, "no such integration")
    return await asyncio.to_thread(engine.integ.test, iid)


@app.get("/api/integrations/{iid}/deliveries")
async def integrations_deliveries(iid: int, token: str = ""):
    _auth(token)
    return await asyncio.to_thread(engine.integ.deliveries, iid)


@app.get("/api/secrets")
async def secrets_list(token: str = ""):
    _auth(token)
    return [row["name"] for row in engine.store.query("SELECT name FROM secrets ORDER BY name")]


@app.post("/api/secrets")
async def secrets_set(req: Request, token: str = ""):
    _auth(token)
    body = await req.json()
    try:
        await asyncio.to_thread(engine.integ.set_secret, body.get("name"), body.get("value") or "")
    except ValueError as error:
        return JSONResponse({"error": str(error)}, 400)
    return {"ok": True}


@app.get("/buy")
async def buy_page(token: str = ""):
    _auth(token)
    return FileResponse(os.path.join(STATIC, "buy.html"), headers={"Cache-Control": "no-cache"})


@app.get("/api/buy")
async def buy_listing(show: str = "wanted", token: str = ""):
    _auth(token)
    return await asyncio.to_thread(buy.listing, show if show in ("wanted", "hidden", "all") else "wanted")


@app.post("/api/buy/settings")
async def buy_settings(req: Request, token: str = ""):
    _auth(token)
    try:
        changed = await asyncio.to_thread(buy.set_settings, await req.json())
    except (TypeError, ValueError) as error:
        return JSONResponse({"error": str(error)}, 400)
    return {"settings": buy.settings, "changed": changed}


@app.post("/api/buy/action")
async def buy_action(req: Request, token: str = ""):
    _auth(token)
    body = await req.json()
    try:
        await asyncio.to_thread(buy.action, body.get("kind"), body.get("adv_no"), body.get("seller_id"), body.get("secs"))
    except ValueError as error:
        return JSONResponse({"error": str(error)}, 400)
    return {"ok": True}


@app.get("/healthz")
async def healthz():
    return {"ok": True, "armed": engine.settings["armed"], "buy_on": buy.settings["on"] if buy else None, "at": time.time()}


@app.websocket("/ws")
async def ws(sock: WebSocket, token: str = ""):
    if TOKEN and token != TOKEN:
        await sock.close(code=4401)
        return
    await sock.accept()
    clients.add(sock)
    await sock.send_text(json.dumps({"type": "hello", "settings": engine.settings,
                                     "sellers": engine.sellers_lists(),
                                     "status": await asyncio.to_thread(engine.status)}, ensure_ascii=False))
    try:
        while True:
            await sock.receive_text()  # client pings; nothing else comes this way
    except WebSocketDisconnect:
        pass
    finally:
        clients.discard(sock)
