"""Archiver: second consumer group that lands the raw stream as Parquet (Bronze layer of the lake).
dt=YYYY-MM-DD/hour=HH partitions, flushed every 10 s or 50k events; offsets committed after the file is written."""
import os, time, uuid, signal, pathlib, datetime
import orjson, pyarrow as pa, pyarrow.parquet as pq
from confluent_kafka import Consumer
from common import config as C

COLS = ["pid", "seq", "type", "ts", "driver_id", "ride_id", "lat", "lon", "status", "speed_kmh",
        "distance_km", "duration_min", "fare_final", "payment"]


def flush(rows):
    if not rows:
        return
    t = datetime.datetime.fromtimestamp(rows[0]["ts"] / 1000)
    d = pathlib.Path(C.LAKE) / "bronze/events" / f"dt={t:%Y-%m-%d}" / f"hour={t:%H}"
    d.mkdir(parents=True, exist_ok=True)
    tbl = pa.table({c: [r.get(c) for r in rows] for c in COLS})
    pq.write_table(tbl, d / f"part-{uuid.uuid4().hex[:8]}.parquet", compression="zstd")


def main():
    cons = Consumer({"bootstrap.servers": C.BOOTSTRAP, "group.id": C.GROUP_ARCHIVER, "enable.auto.commit": False,
                     "auto.offset.reset": "earliest"})
    cons.subscribe([C.TOPIC])
    stop = {"v": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.update(v=True))
    rows, t0 = [], time.time()
    while not stop["v"]:
        for m in cons.consume(2000, 0.5):
            if m.error():
                continue
            try:
                e = orjson.loads(m.value())
                if isinstance(e, dict) and "ts" in e:
                    rows.append(e)
            except Exception:
                pass
        if rows and (len(rows) >= 50000 or time.time() - t0 > 10):
            flush(rows); cons.commit(asynchronous=False); rows, t0 = [], time.time()
    flush(rows); cons.commit(asynchronous=False); cons.close()


if __name__ == "__main__":
    main()
