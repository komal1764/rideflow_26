"""Stream ETL + AI scoring worker (Kafka consumer group `rf-workers`; run N copies).

Guarantees
  * at-least-once: offsets are committed only AFTER the batch is in Redis (+DLQ flushed)
  * exactly-once *effect*: (pid, seq) bitmap in Redis (SETBIT) drops replays/duplicates
  * kill a worker => group rebalances, uncommitted messages are re-read by the survivors
"""
import os, sys, time, signal, collections, datetime
import numpy as np, orjson, redis
from confluent_kafka import Consumer, Producer, KafkaException
from common import config as C
from common.geo import dist_m
from common.pricing import surge
from common.schema import PING, REQ, ACC, START, DONE, CANCEL
from stream.scoring import Scorer
from stream.validate import validate

WID = os.getenv("HOSTNAME", f"w{os.getpid()}")
BATCH = int(os.getenv("BATCH", "500"))


class Window:
    """Sliding 10 s sample window for percentile metrics."""
    def __init__(self, secs=10): self.s, self.d = secs, collections.deque()
    def add(self, arr):
        if len(arr): self.d.append((time.time(), np.asarray(arr, dtype=np.float64)))
    def pct(self, q):
        cut = time.time() - self.s
        while self.d and self.d[0][0] < cut: self.d.popleft()
        if not self.d: return 0.0
        return float(np.percentile(np.concatenate([a for _, a in self.d]), q))


def main():
    r = redis.Redis.from_url(C.REDIS_URL)
    scorer = Scorer()
    cons = Consumer({"bootstrap.servers": C.BOOTSTRAP, "group.id": C.GROUP_WORKERS, "enable.auto.commit": False,
                     "auto.offset.reset": "earliest", "fetch.min.bytes": 1, "fetch.wait.max.ms": 20,
                     "partition.assignment.strategy": "cooperative-sticky", "session.timeout.ms": 10000,
                     "max.poll.interval.ms": 60000})
    dlq = Producer({"bootstrap.servers": C.BOOTSTRAP, "acks": "all", "enable.idempotence": True, "linger.ms": 5})
    cons.subscribe([C.TOPIC])
    stop = {"v": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.update(v=True))
    signal.signal(signal.SIGINT, lambda *_: stop.update(v=True))
    e2e, ai, cnt = Window(), Window(), collections.Counter()
    tm = collections.defaultdict(float)          # per-stage timing, reported in the heartbeat
    hb = {"last": time.time(), "win": time.time()}

    def heartbeat():
        if time.time() - hb["last"] < 1.0:
            return
        el = time.time() - hb["win"]
        r.hset("rf:metrics", WID, orjson.dumps({"eps": cnt["n"] / el, "e2e_p50": e2e.pct(50), "e2e_p95": e2e.pct(95), "ai_p95": ai.pct(95),
                                          "dup": cnt["dup"], "dlq": cnt["dlq"], "ts": time.time(),
                                          "stage_ms": {k: round(tm[k] / max(1, tm["batches"]) * 1000, 1) for k in ("consume", "dedupe", "ai_redis_read", "ai_predict", "write", "dlq_flush", "commit", "total")},
                                          "batch": round(tm["events"] / max(1, tm["batches"]))}))
        r.hincrby("rf:totals", "processed", cnt["n"]); r.hincrby("rf:totals", "dup", cnt["dup"]); r.hincrby("rf:totals", "dlq", cnt["dlq"])
        cnt.clear(); tm.clear(); hb["last"] = hb["win"] = time.time()

    print(f"[{WID}] started", flush=True)

    while not stop["v"]:
        tc = time.perf_counter()
        msgs = cons.consume(BATCH, 0.05)
        if not msgs:
            heartbeat()
            continue
        tb = time.perf_counter(); tm["consume"] += tb - tc
        evs, raws = [], []
        for m in msgs:
            if m.error():
                continue
            try:
                evs.append(orjson.loads(m.value())); raws.append(m.value())
            except Exception:
                dlq.produce(C.TOPIC_DLQ, value=m.value(), headers={"reason": "bad_json"}); cnt["dlq"] += 1
        # ---- 1. exactly-once effect: dedupe on (pid, seq) -------------------------------------
        p = r.pipeline(transaction=False)
        keep = []
        for e, raw in zip(evs, raws):
            pid, seq = e.get("pid"), e.get("seq")
            if isinstance(pid, str) and isinstance(seq, int) and seq >= 0:
                keep.append((e, raw)); p.setbit(f"rf:seen:{pid}", seq, 1)
            else:
                dlq.produce(C.TOPIC_DLQ, value=raw, headers={"reason": "no_pid_seq"}); cnt["dlq"] += 1
        _t = time.perf_counter()
        olds = p.execute() if keep else []
        tm["dedupe"] += time.perf_counter() - _t
        # ---- 2. validate -----------------------------------------------------------------------
        good = []
        for (e, raw), old in zip(keep, olds):
            if old:
                cnt["dup"] += 1; continue
            why = validate(e)
            if why:
                dlq.produce(C.TOPIC_DLQ, value=raw, headers={"reason": why}); cnt["dlq"] += 1
            else:
                good.append(e)
        pings = {e["driver_id"]: e for e in good if e["type"] == PING}      # last ping per driver wins
        reqs = [e for e in good if e["type"] == REQ]
        others = [e for e in good if e["type"] in (ACC, START, DONE, CANCEL)]
        feed = []
        now = time.time()
        minute = int(now // 60)

        # ---- 3. read-side: supply/demand for the cells being scored -----------------------------
        if reqs:
            t0 = time.perf_counter()
            cells = sorted({C.cell_of(e["lat"], e["lon"]) for e in reqs})
            p = r.pipeline(transaction=False)
            p.hmget("rf:supply", cells); p.hmget(f"rf:demand:{minute}", cells); p.hmget(f"rf:demand:{minute - 1}", cells)
            _t = time.perf_counter(); sup, d0, d1 = p.execute(); tm["ai_redis_read"] += time.perf_counter() - _t
            sd = {c: (int(a or 0), int(b or 0) + int(c2 or 0)) for c, a, b, c2 in zip(cells, sup, d0, d1)}
            dt = datetime.datetime.now()
            X = np.array([[max(0.3, 1.3 * dist_m(e["lat"], e["lon"], e.get("dest_lat", e["lat"]), e.get("dest_lon", e["lon"])) / 1000),
                           dt.hour, dt.isoweekday(), e.get("passengers", 1)] for e in reqs], dtype=np.float32)
            _t = time.perf_counter(); eta, base = scorer.score(X); tm["ai_predict"] += time.perf_counter() - _t                                  # <-- AI scoring
            ai_ms = (time.perf_counter() - t0) * 1000
            ai.add([ai_ms] * len(reqs))

        dones = [e for e in others if e["type"] == DONE]
        quotes = {}
        if dones:
            p = r.pipeline(transaction=False)
            for e in dones: p.hmget(f"rf:ride:{e['ride_id']}", ["base", "eta"])
            quotes = {e["ride_id"]: v for e, v in zip(dones, p.execute())}

        # ---- 4. write-side: one pipeline round-trip -------------------------------------------
        w = r.pipeline(transaction=False)
        # driver supply bookkeeping (a driver is "supply" only while idle)
        if pings:
            ids = list(pings)
            prev = r.hmget("rf:driver_cell", ids)
            upd = {}
            for did, old in zip(ids, prev):
                e = pings[did]
                new = C.cell_of(e["lat"], e["lon"]) if e.get("status") == "I" else "-"
                old = old.decode() if old else "-"
                if new != old:
                    if old != "-": w.hincrby("rf:supply", old, -1)
                    if new != "-": w.hincrby("rf:supply", new, 1)
                    upd[did] = new
            if upd: w.hset("rf:driver_cell", mapping=upd)
            w.hset("rf:drivers", mapping={d: f"{e['lat']},{e['lon']},{e.get('status','I')},{e['ts']}" for d, e in pings.items()})
        for i, e in enumerate(reqs):
            c = C.cell_of(e["lat"], e["lon"])
            s_, d_ = sd[c]
            sg = surge(d_ + 1, s_)
            quote = round(float(base[i]) * sg, 0)
            w.hincrby(f"rf:demand:{minute}", c, 1); w.expire(f"rf:demand:{minute}", 600)
            w.hset(f"rf:ride:{e['ride_id']}", mapping={"status": "REQUESTED", "base": float(base[i]), "eta": float(eta[i]), "surge": sg, "quote": quote})
            w.expire(f"rf:ride:{e['ride_id']}", 3600)
            w.hincrby("rf:kpi", "requests", 1); w.hincrbyfloat("rf:kpi", "surge_sum", sg); w.hincrby("rf:kpi", "surge_n", 1)
            feed.append({"id": e["ride_id"], "t": "REQ", "lat": e["lat"], "lon": e["lon"], "quote": quote, "eta": round(float(eta[i]), 1),
                         "surge": sg, "ts": e["ts"], "km": round(float(X[i][0]), 1)})
        for e in others:
            t = e["type"]; rid = e["ride_id"]
            st = {ACC: "ACCEPTED", START: "ON_TRIP", DONE: "COMPLETED", CANCEL: "CANCELLED"}[t]
            w.hset(f"rf:ride:{rid}", "status", st)
            w.hincrby("rf:kpi", {ACC: "accepted", START: "started", DONE: "completed", CANCEL: "cancelled"}[t], 1)
            if t == DONE:
                w.hincrbyfloat("rf:kpi", "revenue", float(e.get("fare_final", 0)))
                w.hincrbyfloat("rf:kpi", "km", float(e.get("distance_km", 0)))
                b, et = quotes.get(rid, (None, None))
                if b is not None and et is not None:           # AI quality: quote vs. what really happened
                    w.hincrbyfloat("rf:kpi", "fare_abs_err", abs(float(b) - float(e["fare_final"])))
                    w.hincrbyfloat("rf:kpi", "eta_abs_err", abs(float(et) - float(e["duration_min"])))
                    w.hincrby("rf:kpi", "ai_n", 1)
            feed.append({"id": rid, "t": t.replace("RIDE_", ""), "lat": e["lat"], "lon": e["lon"], "ts": e["ts"],
                         "fare": e.get("fare_final")})
        _t = time.perf_counter(); w.execute(); tm["write"] += time.perf_counter() - _t
        # ---- 6. push to the live UI (Redis pub/sub -> API -> WebSocket) -----------------------
        if pings or feed:
            r.publish("rf:live", orjson.dumps({"d": [[d, e["lat"], e["lon"], e.get("status", "I"), e["ts"], e.get("heading", 0)] for d, e in pings.items()], "r": feed}))
        if len(dlq): _t = time.perf_counter(); dlq.flush(5); tm["dlq_flush"] += time.perf_counter() - _t                       # DLQ must be durable before we commit
        # ---- 7. commit offsets only now -------------------------------------------------------
        try:
            _t = time.perf_counter(); cons.commit(asynchronous=False); tm["commit"] += time.perf_counter() - _t
        except KafkaException as ex:   # rebalance during commit: batch already in Redis; new owner re-reads it, dedupe drops the replay
            print(f'[{WID}] commit skipped: {ex}', flush=True)
        done_t = time.time() * 1000
        e2e.add([done_t - e["ts"] for e in good])
        cnt["n"] += len(msgs)
        tm["total"] += time.perf_counter() - tb; tm["batches"] += 1; tm["events"] += len(msgs)
        heartbeat()

    # flush counters accumulated since the last heartbeat so totals stay exact on shutdown
    r.hincrby("rf:totals", "processed", cnt["n"]); r.hincrby("rf:totals", "dup", cnt["dup"]); r.hincrby("rf:totals", "dlq", cnt["dlq"])
    cons.close(); dlq.flush(5)
    print(f"[{WID}] stopped cleanly", flush=True)


if __name__ == "__main__":
    main()
