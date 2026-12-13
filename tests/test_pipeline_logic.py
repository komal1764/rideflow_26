"""Runs the REAL worker loop against an in-memory Kafka + fakeredis, fed by the REAL simulator.
Proves: dedupe, DLQ, supply/demand, AI scoring, KPIs, metrics, no-loss bitmap == delivered."""
import json, signal, types, collections
import fakeredis, orjson, pytest
from common import config as C
from sim.roads import RoadNet
from sim.simulator import Fleet, Sink


class CaptureSink(Sink):
    def __init__(self):
        super().__init__("simT", True); self.out, self.dups = [], 0
    def send(self, key, value, count=True):
        self.out.append((key, value)); self.delivered += count; self.dups += (not count)


class Args:
    rate = 3000; scale = 150.0; req_per_driver = 0.01; hour = 18; dirty = 0.02; ping_s = 2


class Msg:
    def __init__(self, v): self.v = v
    def error(self): return None
    def value(self): return self.v


def test_end_to_end(monkeypatch):
    prof = json.load(open(C.PROFILE_PATH))
    net = RoadNet(C.ROADS_PATH)
    sink = CaptureSink()
    fleet = Fleet("simT", 1500, 3000, net, prof, Args)
    import threading
    fleet.run(sink, 9, threading.Event())
    pending = collections.deque(Msg(v) for _, v in sink.out)
    assert len(pending) > 5000

    fr = fakeredis.FakeRedis()
    dlq_log = []

    class FC:
        def __init__(self, *_): pass
        def subscribe(self, *_): pass
        def consume(self, n, t):
            if not pending:
                signal.raise_signal(signal.SIGTERM); return []
            return [pending.popleft() for _ in range(min(n, len(pending)))]
        def commit(self, **k): pass
        def close(self): pass

    class FP:
        def __init__(self, *_): pass
        def produce(self, topic, value=None, headers=None, **k): dlq_log.append((headers or {}).get("reason"))
        def flush(self, *_): pass
        def __len__(self): return 0

    import stream.worker as W
    monkeypatch.setattr(W, "Consumer", FC); monkeypatch.setattr(W, "Producer", FP)
    monkeypatch.setattr(W.redis.Redis, "from_url", staticmethod(lambda *_: fr))
    W.main()

    seen = fr.bitcount("rf:seen:simT")
    assert seen == sink.delivered, "every unique delivered (pid,seq) must be processed exactly once"
    tot = {k.decode(): int(v) for k, v in fr.hgetall("rf:totals").items()}
    assert tot.get("dup", 0) == sink.dups and sink.dups > 0
    assert len(dlq_log) > 0 and set(dlq_log) == {"out_of_bbox"}
    kpi = {k.decode(): float(v) for k, v in fr.hgetall("rf:kpi").items()}
    assert kpi["requests"] > 20 and kpi["completed"] > 0 and kpi["revenue"] > 0 and kpi["ai_n"] > 0
    assert all(int(v) >= 0 for v in fr.hgetall("rf:supply").values())
    assert fr.hlen("rf:drivers") > 1000
    print("KPI", kpi, "| dups", sink.dups, "| dlq", len(dlq_log), "| fare MAE", kpi["fare_abs_err"] / kpi["ai_n"])
