#!/usr/bin/env python3
"""
Order book recorder and data server.

It listens to the Binance order book all day, saves one snapshot every second,
and gives them to the web page over a simple address:

    /health                        is the server alive
    /snaps?since=UNIX&every=SEC    snapshots newer than "since", thinned to one per "every" seconds
    /trades?since=UNIX             traded volume per second per price (buy and sell), saved on disk

Install once:   pip install aiohttp
Run:            python3 server.py
"""
import asyncio
import json
import os
import time
from collections import deque

import aiohttp
from aiohttp import web

SYMBOL = os.environ.get("SYMBOL", "BTCUSDT").upper()
STEP = 10                    # price bucket in dollars
RANGE_PCT = 0.007            # keep prices within 0.7 percent of the market (fine buckets)
FAR_PCT = float(os.environ.get("FAR_PCT", "0.03"))   # farther levels, up to 3 percent, in coarse buckets
FAR_STEP = 50                # coarse bucket size in dollars
FAR_EVERY = 10               # save the far levels once every 10 seconds (they change slowly)
SNAP_EVERY = 1.0             # one snapshot per second
KEEP_SECONDS = 2 * 86400     # keep two days
DATA_DIR = os.environ.get("DATA_DIR") or os.environ.get("RAILWAY_VOLUME_MOUNT_PATH") or "."          # put a Railway Volume path here to keep data after restarts
DATA_FILE = os.environ.get("DATA_FILE", os.path.join(DATA_DIR, "snaps.jsonl"))
TRADES_FILE = os.environ.get("TRADES_FILE", os.path.join(DATA_DIR, "trades.jsonl"))
TRADE_BUCKET = float(os.environ.get("TRADE_BUCKET", "0.1"))   # price bucket for traded volume
TRADE_KEEP = 2 * 86400
TRADE_WS = "wss://data-stream.binance.vision/ws/%s@aggTrade" % SYMBOL.lower()
MAX_TRADE_OUT = 90000
PORT = int(os.environ.get("PORT", "8080"))
WS_URL = "wss://data-stream.binance.vision/ws/%s@depth@1000ms" % SYMBOL.lower()
REST_URL = "https://data-api.binance.vision/api/v3/depth?symbol=%s&limit=5000" % SYMBOL
MAX_OUT = 20000

snaps = deque()              # (time, json text), oldest first
book = {"bids": {}, "asks": {}, "last_u": 0, "synced": False, "buf": [], "loading": False}
status = {"ws": False, "error": "", "started": time.time()}
out_file = None
tr_file = None
tr_recs = deque()            # (second, json text)
tr_cur = {"sec": 0, "m": {}}


def log(msg):
    print(time.strftime("%H:%M:%S"), msg, flush=True)


def load_file():
    global out_file
    cutoff = time.time() - KEEP_SECONDS
    kept = []
    if os.path.exists(DATA_FILE):
        with open(DATA_FILE, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    t = json.loads(line)["t"]
                except Exception:
                    continue
                if t >= cutoff:
                    kept.append((t, line))
    for item in kept:
        snaps.append(item)
    with open(DATA_FILE, "w", encoding="utf-8") as f:
        for _, line in kept:
            f.write(line + "\n")
    out_file = open(DATA_FILE, "a", encoding="utf-8")
    log("loaded %d old snapshots" % len(kept))


def load_trades():
    global tr_file
    cutoff = time.time() - TRADE_KEEP
    kept = []
    if os.path.exists(TRADES_FILE):
        with open(TRADES_FILE, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    t = json.loads(line)["t"]
                except Exception:
                    continue
                if t >= cutoff:
                    kept.append((t, line))
    for item in kept:
        tr_recs.append(item)
    with open(TRADES_FILE, "w", encoding="utf-8") as f:
        for _, line in kept:
            f.write(line + "\n")
    tr_file = open(TRADES_FILE, "a", encoding="utf-8")
    log("loaded %d old trade seconds" % len(kept))


def flush_trades(sec):
    m = tr_cur["m"]
    if not m or tr_file is None:
        tr_cur["m"] = {}
        return
    items = [[round(k * TRADE_BUCKET, 2), round(v[0], 5), round(v[1], 5)] for k, v in sorted(m.items())]
    text = json.dumps({"t": sec, "x": items}, separators=(",", ":"))
    tr_recs.append((sec, text))
    tr_file.write(text + "\n")
    tr_file.flush()
    tr_cur["m"] = {}
    cutoff = sec - TRADE_KEEP
    while tr_recs and tr_recs[0][0] < cutoff:
        tr_recs.popleft()


def add_trade(d):
    sec = int(d["T"] // 1000)
    if tr_cur["sec"] and sec > tr_cur["sec"]:
        flush_trades(tr_cur["sec"])
    if sec >= tr_cur["sec"]:
        tr_cur["sec"] = sec
    k = int(round(float(d["p"]) / TRADE_BUCKET))
    v = tr_cur["m"].get(k)
    if v is None:
        v = [0.0, 0.0]
        tr_cur["m"][k] = v
    q = float(d["q"])
    if d["m"]:
        v[1] += q        # buyer is the maker -> a sell hit the book
    else:
        v[0] += q


async def trade_loop():
    while True:
        try:
            async with aiohttp.ClientSession() as session:
                async with session.ws_connect(TRADE_WS, heartbeat=20) as ws:
                    log("trade stream connected")
                    async for msg in ws:
                        if msg.type != aiohttp.WSMsgType.TEXT:
                            continue
                        d = json.loads(msg.data)
                        if "T" in d and "p" in d:
                            add_trade(d)
        except Exception as e:
            log("trade stream error: %s" % e)
        await asyncio.sleep(5)


async def trade_flush_loop():
    while True:
        await asyncio.sleep(2)
        if tr_cur["sec"] and tr_cur["m"] and int(time.time()) - tr_cur["sec"] >= 2:
            flush_trades(tr_cur["sec"])


def apply_diff(d):
    """returns False when we missed something and must start again"""
    if d["u"] <= book["last_u"]:
        return True
    if d["U"] > book["last_u"] + 1:
        return False
    for p, q in d["b"]:
        if float(q) == 0:
            book["bids"].pop(p, None)
        else:
            book["bids"][p] = float(q)
    for p, q in d["a"]:
        if float(q) == 0:
            book["asks"].pop(p, None)
        else:
            book["asks"][p] = float(q)
    book["last_u"] = d["u"]
    return True


async def load_snapshot(session):
    if book["loading"]:
        return
    book["loading"] = True
    try:
        while True:
            try:
                async with session.get(REST_URL, timeout=aiohttp.ClientTimeout(total=30)) as r:
                    if r.status != 200:
                        try:
                            wait = int(r.headers.get("Retry-After", "60"))
                        except ValueError:
                            wait = 60
                        status["error"] = "snapshot http %d" % r.status
                        log("snapshot refused (%d), waiting %ds" % (r.status, max(wait, 30)))
                        await asyncio.sleep(max(wait, 30))
                        continue
                    d = await r.json()
                break
            except Exception as e:
                status["error"] = "snapshot error: %s" % e
                log("snapshot error: %s" % e)
                await asyncio.sleep(10)
        book["bids"] = {p: float(q) for p, q in d["bids"]}
        book["asks"] = {p: float(q) for p, q in d["asks"]}
        book["last_u"] = d["lastUpdateId"]
        pending = [e for e in book["buf"] if e["u"] > book["last_u"]]
        book["buf"] = []
        book["synced"] = True
        status["error"] = ""
        for e in pending:
            if not apply_diff(e):
                book["synced"] = False
                book["buf"] = [e]
                book["loading"] = False
                await load_snapshot(session)
                return
        log("order book synced")
    finally:
        book["loading"] = False


async def book_loop():
    while True:
        try:
            async with aiohttp.ClientSession() as session:
                async with session.ws_connect(WS_URL, heartbeat=20) as ws:
                    status["ws"] = True
                    book["synced"] = False
                    book["buf"] = []
                    log("connected to Binance")
                    asyncio.create_task(load_snapshot(session))
                    async for msg in ws:
                        if msg.type != aiohttp.WSMsgType.TEXT:
                            continue
                        d = json.loads(msg.data)
                        if "u" not in d:
                            continue
                        if not book["synced"]:
                            book["buf"].append(d)
                            if len(book["buf"]) > 3000:
                                book["buf"].pop(0)
                        elif not apply_diff(d):
                            book["synced"] = False
                            book["buf"] = [d]
                            asyncio.create_task(load_snapshot(session))
        except Exception as e:
            status["error"] = "stream error: %s" % e
            log("stream error: %s" % e)
        status["ws"] = False
        book["synced"] = False
        await asyncio.sleep(5)


async def snapshot_loop():
    snapshot_loop.last_far = 0
    while True:
        await asyncio.sleep(SNAP_EVERY)
        if not book["synced"] or not book["bids"] or not book["asks"]:
            continue
        best = max(float(p) for p in book["bids"])
        lo = best * (1 - RANGE_PCT)
        hi = best * (1 + RANGE_PCT)
        b, a = {}, {}
        for p, q in book["bids"].items():
            v = float(p)
            if v < lo:
                continue
            k = int(v // STEP * STEP)
            b[k] = b.get(k, 0) + q
        for p, q in book["asks"].items():
            v = float(p)
            if v > hi:
                continue
            k = int(v // STEP * STEP)
            a[k] = a.get(k, 0) + q
        t = round(time.time(), 1)
        rec = {
            "t": t,
            "b": [[k, round(q, 3)] for k, q in sorted(b.items())],
            "a": [[k, round(q, 3)] for k, q in sorted(a.items())],
        }
        if int(t) % FAR_EVERY == 0 and t - snapshot_loop.last_far >= FAR_EVERY - 1:
            snapshot_loop.last_far = t
            flo, fhi = best * (1 - FAR_PCT), best * (1 + FAR_PCT)
            fb, fa = {}, {}
            for p, q in book["bids"].items():
                v = float(p)
                if flo <= v < lo:
                    k = int(v // FAR_STEP * FAR_STEP)
                    fb[k] = fb.get(k, 0) + q
            for p, q in book["asks"].items():
                v = float(p)
                if hi < v <= fhi:
                    k = int(v // FAR_STEP * FAR_STEP)
                    fa[k] = fa.get(k, 0) + q
            rec["fb"] = [[k, round(q, 2)] for k, q in sorted(fb.items())]
            rec["fa"] = [[k, round(q, 2)] for k, q in sorted(fa.items())]
        text = json.dumps(rec, separators=(",", ":"))
        snaps.append((t, text))
        out_file.write(text + "\n")
        out_file.flush()
        cutoff = t - KEEP_SECONDS
        while snaps and snaps[0][0] < cutoff:
            snaps.popleft()


@web.middleware
async def cors(request, handler):
    if request.method == "OPTIONS":
        resp = web.Response()
    else:
        resp = await handler(request)
    resp.headers["Access-Control-Allow-Origin"] = "*"
    resp.headers["Access-Control-Allow-Methods"] = "GET, OPTIONS"
    return resp


async def h_health(request):
    return web.json_response({
        "ok": True,
        "symbol": SYMBOL,
        "synced": book["synced"],
        "stream": status["ws"],
        "snapshots": len(snaps),
        "trade_seconds": len(tr_recs),
        "disk": os.path.abspath(DATA_DIR),
        "last": snaps[-1][0] if snaps else None,
        "error": status["error"],
        "uptime_seconds": int(time.time() - status["started"]),
    })


async def h_snaps(request):
    try:
        since = float(request.query.get("since", "0"))
        every = max(1.0, float(request.query.get("every", "1")))
    except ValueError:
        return web.json_response({"error": "bad query"}, status=400)
    fresh = []
    for t, text in reversed(snaps):
        if t <= since:
            break
        fresh.append((t, text))
    fresh.reverse()
    picked = []
    last = -1e18
    for t, text in fresh:
        if t - last >= every:
            picked.append(text)
            last = t
    picked = picked[-MAX_OUT:]
    body = '{"symbol":"%s","step":%d,"snaps":[%s]}' % (SYMBOL, STEP, ",".join(picked))
    resp = web.Response(text=body, content_type="application/json")
    resp.enable_compression()
    return resp


async def h_trades(request):
    try:
        since = float(request.query.get("since", "0"))
    except ValueError:
        return web.json_response({"error": "bad query"}, status=400)
    fresh = []
    for t, text in reversed(tr_recs):
        if t <= since:
            break
        fresh.append(text)
        if len(fresh) >= MAX_TRADE_OUT:
            break
    fresh.reverse()
    body = '{"symbol":"%s","bucket":%s,"secs":[%s]}' % (SYMBOL, TRADE_BUCKET, ",".join(fresh))
    resp = web.Response(text=body, content_type="application/json")
    resp.enable_compression()
    return resp


async def on_start(app):
    os.makedirs(DATA_DIR, exist_ok=True)
    load_file()
    load_trades()
    app["tasks"] = [asyncio.create_task(book_loop()), asyncio.create_task(snapshot_loop()),
                    asyncio.create_task(trade_loop()), asyncio.create_task(trade_flush_loop())]


async def on_stop(app):
    for t in app["tasks"]:
        t.cancel()


def make_app():
    app = web.Application(middlewares=[cors])
    app.router.add_get("/health", h_health)
    app.router.add_get("/snaps", h_snaps)
    app.router.add_get("/trades", h_trades)
    app.on_startup.append(on_start)
    app.on_cleanup.append(on_stop)
    return app


if __name__ == "__main__":
    log("starting on port %d for %s" % (PORT, SYMBOL))
    web.run_app(make_app(), host="0.0.0.0", port=PORT, print=None)
