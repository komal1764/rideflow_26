"""API + WebSocket push gateway.

Workers PUBLISH every processed batch on Redis channel rf:live; this service coalesces those deltas and
PUSHES them to every browser 4x/s over WebSocket. The page never polls.
"""
import asyncio, json, os, threading, time
import orjson, redis.asyncio as aredis
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from common import config as C
from common.pricing import surge

app = FastAPI(title="RideFlow")
R = aredis.from_url(C.REDIS_URL)
clients: set = set()
buf = {"d": {}, "r": []}
lag_state = {"total": 0, "parts": {}, "ts": 0}
last_rides: list = []


def lag_thread():
    """Consumer lag = high watermark - committed offset, per partition (group rf-workers)."""
    from confluent_kafka import Consumer, TopicPartition
    c = Consumer({"bootstrap.servers": C.BOOTSTRAP, "group.id": C.GROUP_WORKERS, "enable.auto.commit": False})
    while True:
        try:
            tps = [TopicPartition(C.TOPIC, i) for i in range(C.PARTITIONS)]
            com = c.committed(tps, timeout=5)
            parts, total = {}, 0
            for tp in com:
                lo, hi = c.get_watermark_offsets(TopicPartition(C.TOPIC, tp.partition), timeout=5, cached=False)
                off = tp.offset if tp.offset >= 0 else lo
                parts[tp.partition] = max(0, hi - off); total += parts[tp.partition]
            lag_state.update(total=total, parts=parts, ts=time.time())
        except Exception as e:  # broker down during chaos test => keep last value, keep trying
            lag_state["err"] = str(e); lag_state["total"] = -1
        time.sleep(2)


@app.on_event("startup")
async def startup():
    threading.Thread(target=lag_thread, daemon=True).start()
    asyncio.create_task(subscriber()); asyncio.create_task(broadcaster()); asyncio.create_task(stats_loop())


async def subscriber():
    while True:
        try:
            ps = R.pubsub(); await ps.subscribe("rf:live")
            async for m in ps.listen():
                if m["type"] != "message":
                    continue
                o = orjson.loads(m["data"])
                for row in o["d"]:
                    buf["d"][row[0]] = row
                buf["r"].extend(o["r"])
        except Exception:
            await asyncio.sleep(1)


async def broadcaster():
    while True:
        await asyncio.sleep(0.25)
        if not clients or (not buf["d"] and not buf["r"]):
            buf["d"].clear(); buf["r"].clear(); continue
        rides = buf["r"][-300:]
        msg = orjson.dumps({"k": "delta", "d": list(buf["d"].values()), "r": rides, "sent": int(time.time() * 1000)}).decode()
        last_rides.extend(rides); del last_rides[:-60]
        buf["d"].clear(); buf["r"].clear()
        await asyncio.gather(*[safe_send(w, msg) for w in list(clients)])


async def safe_send(ws, msg):
    try:
        await ws.send_text(msg)
    except Exception:
        clients.discard(ws)


async def collect_stats():
    mins = int(time.time() // 60)
    p = R.pipeline()
    p.hgetall("rf:kpi"); p.hgetall("rf:supply"); p.hgetall(f"rf:demand:{mins}"); p.hgetall(f"rf:demand:{mins - 1}")
    p.hgetall("rf:totals"); p.hgetall("rf:delivered"); p.hgetall("rf:metrics")
    kpi, sup, d0, d1, tot, dlv, mh = await p.execute()
    dec = lambda h: {k.decode(): v.decode() for k, v in h.items()}
    kpi, sup, d0, d1, tot, dlv = map(dec, (kpi, sup, d0, d1, tot, dlv))
    ms = []
    if mh:
        for v in mh.values():
            if v: ms.append(orjson.loads(v))
    ms = [m for m in ms if time.time() - m["ts"] < 5]
    stage = {}
    for m_ in ms:
        for k_, v_ in (m_.get("stage_ms") or {}).items():
            stage[k_] = max(stage.get(k_, 0), v_)
    f = lambda k: float(kpi.get(k, 0))
    cells = []
    for c in set(d0) | set(d1):
        d = int(d0.get(c, 0)) + int(d1.get(c, 0)); s = max(0, int(sup.get(c, 0)))
        la, lo = C.cell_center(c); cells.append([la, lo, surge(d, s), d, s])
    n_ai = max(1, f("ai_n"))
    return {
        "k": "stats",
        "kpi": {"requests": int(f("requests")), "completed": int(f("completed")), "cancelled": int(f("cancelled")),
                "active": max(0, int(f("accepted") - f("completed") - f("cancelled"))), "revenue": round(f("revenue")),
                "avg_surge": round(f("surge_sum") / max(1, f("surge_n")), 2),
                "idle_drivers": max(0, sum(int(v) for v in sup.values()))},
        "metrics": {"eps": round(sum(m["eps"] for m in ms)), "workers": len(ms),
                    "e2e_p50": round(max([m["e2e_p50"] for m in ms] or [0])), "e2e_p95": round(max([m["e2e_p95"] for m in ms] or [0])),
                    "ai_p95": round(max([m["ai_p95"] for m in ms] or [0]), 1),
                    "lag": lag_state["total"], "lag_parts": lag_state["parts"], "stage_ms": stage,
                    "processed": int(tot.get("processed", 0)), "dup": int(tot.get("dup", 0)), "dlq": int(tot.get("dlq", 0)),
                    "delivered": sum(int(v) for v in dlv.values()),
                    "fare_mae": round(f("fare_abs_err") / n_ai, 1), "eta_mae": round(f("eta_abs_err") / n_ai, 1)},
        "cells": cells,
    }


async def stats_loop():
    while True:
        try:
            if clients:
                msg = json.dumps(await collect_stats())
                await asyncio.gather(*[safe_send(w, msg) for w in list(clients)])
        except Exception as e:
            print("stats error", e)
        await asyncio.sleep(1)


@app.websocket("/ws")
async def ws(w: WebSocket):
    await w.accept()
    clients.add(w)
    try:
        snap = {k.decode(): v.decode() for k, v in (await R.hgetall("rf:drivers")).items()}
        rows = []
        for k, v in snap.items():
            la, lo, st, ts = v.split(","); rows.append([k, float(la), float(lo), st, int(ts), 0])
        await w.send_text(json.dumps({"k": "snapshot", "d": rows, "r": last_rides[-40:]}))
        await w.send_text(json.dumps(await collect_stats()))
        while True:
            await w.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        clients.discard(w)


@app.get("/health")
async def health():
    return {"ok": True, "redis": await R.ping(), "lag": lag_state["total"]}


@app.get("/api/stats")
async def stats():
    return JSONResponse(await collect_stats())


@app.get("/")
async def index():
    return FileResponse(os.path.join(os.path.dirname(__file__), "static/index.html"))
