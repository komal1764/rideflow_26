"""RideFlow simulator – a fleet of drivers moving on the real Mumbai road network, riders requesting
trips whose demand curve / trip lengths come from the NYC gold profile.

  python -m sim.simulator --rate 5000 --duration 600 --procs 2
  python -m sim.simulator --dry-run --rate 5000 --duration 10     # generator benchmark, no Kafka

Every event carries (pid, seq): QA uses them to prove zero loss (see qa/verify_no_loss.py).
"""
import argparse, bisect, heapq, json, math, multiprocessing as mp, os, random, signal, time, uuid
import numpy as np, orjson
from common import config as C
from common.geo import dist_m
from common.schema import PING, REQ, ACC, START, DONE, CANCEL
from sim.roads import RoadNet, Mover


class Sink:
    """Kafka producer (acks=all + idempotence) or a counting dry-run sink."""
    def __init__(self, pid, dry):
        self.pid, self.dry, self.delivered, self.errors = pid, dry, 0, 0
        self.r = None
        if not dry:
            from confluent_kafka import Producer
            import redis
            self.p = Producer({"bootstrap.servers": C.BOOTSTRAP, "acks": "all", "enable.idempotence": True,
                               "linger.ms": 10, "batch.num.messages": 2000, "compression.type": "lz4",
                               "queue.buffering.max.messages": 500000, "delivery.timeout.ms": 120000,
                               "retries": 10_000_000, "max.in.flight.requests.per.connection": 5})
            self.r = redis.Redis.from_url(C.REDIS_URL)
            self._last = 0.0

    def _cb(self, err, msg):
        if err is None:
            self.delivered += 1
        else:
            self.errors += 1

    def send(self, key, value, count=True):
        if self.dry:
            self.delivered += count
            return
        while True:
            try:
                self.p.produce(C.TOPIC, key=key, value=value, on_delivery=self._cb if count else None)
                break
            except BufferError:
                self.p.poll(0.05)

    def tick(self, force=False):
        if self.dry:
            return
        self.p.poll(0)
        if force or time.time() - self._last > 1.0:
            self._last = time.time()
            self.r.hset("rf:delivered", self.pid, self.delivered)

    def close(self):
        if not self.dry:
            self.p.flush(60)
            self.tick(force=True)


class Fleet:
    def __init__(self, pid, n, rate, net, prof, args):
        self.pid, self.n, self.rate, self.net, self.args = pid, n, rate, net, args
        self.rng = random.Random(hash(pid) & 0xFFFF)
        self.seq = 0
        self.prof = prof
        self.dq = prof["dist_km_quantiles"]
        self.hw = prof["hourly_weight"]
        sp = prof["median_speed_kmh"]
        self.mv, self.speed, self.status, self.ride, self.last_t = [], [], [], [], []
        self.lat = np.zeros(n); self.lon = np.zeros(n); self.idle = np.ones(n, dtype=bool)
        now = time.time()
        for i in range(n):
            ri, d, la, lo = net.sample_point(hot=False)
            self.mv.append(Mover(ri, d, self.rng.choice((1, -1))))
            self.speed.append(min(55, max(12, self.rng.gauss(sp * 1.6, 6))))
            self.status.append("I"); self.ride.append(None); self.last_t.append(now)
            self.lat[i], self.lon[i] = la, lo
        self.cursor = 0
        self.pending = []           # heap of (due, kind, payload)
        self.ride_no = 0
        self.prev_bytes = None

    # --------------------------------------------------------------------------------------------
    def _emit(self, sink, typ, key, **kw):
        self.seq += 1
        ev = {"pid": self.pid, "seq": self.seq, "type": typ, "ts": int(time.time() * 1000), **kw}
        b = orjson.dumps(ev)
        a = self.args
        r = self.rng.random()
        if a.dirty and r < a.dirty / 2:                   # corrupt: impossible coordinates
            ev["lat"], ev["lon"] = 0.0, 0.0
            b = orjson.dumps(ev)
        sink.send(key, b)
        if a.dirty and a.dirty / 2 <= r < a.dirty:        # duplicate delivery (same pid+seq)
            sink.send(key, b, count=False)

    def _ping(self, sink, i):
        la, lo, hd = self.mv[i].pos(self.net)
        self.lat[i], self.lon[i] = la, lo
        self._emit(sink, PING, f"{self.pid}-d{i}", driver_id=f"{self.pid}-d{i}", lat=round(la, 6), lon=round(lo, 6),
                   speed_kmh=round(self.speed[i] if self.status[i] != "I" else self.speed[i] * 0.8, 1),
                   heading=round(hd), status=self.status[i], ride_id=(self.ride[i] or {}).get("id"))

    def _advance(self, i, now):
        dt = now - self.last_t[i]
        self.last_t[i] = now
        m = self.mv[i]
        r = self.ride[i]
        target = r["tgt"] if r else None
        m.advance(self.net, self.speed[i] / 3.6 * dt * self.args.scale, target)
        p = m.pos(self.net)
        self.lat[i], self.lon[i] = p[0], p[1]
        return p

    # --------------------------------------------------------------------------------------------
    def new_request(self, sink, now):
        net = self.net
        self.ride_no += 1
        rid = f"{self.pid}-r{self.ride_no}"
        _, _, la, lo = net.sample_point(hot=True)
        want = self.dq[self.rng.randrange(len(self.dq))] * 2.2 + 0.4   # km; Mumbai trips run longer than NYC's
        best = None
        for _ in range(25):
            _, _, dla, dlo = net.sample_point(hot=True)
            gap = abs(dist_m(la, lo, dla, dlo) / 1000 - want)
            if best is None or gap < best[0]:
                best = (gap, dla, dlo)
        pay = self.rng.choices(["UPI", "CASH", "CARD"], [0.55, 0.3, 0.15])[0]
        ride = {"id": rid, "pu": (la, lo), "do": (best[1], best[2]), "t_req": now, "pay": pay,
                "pax": self.rng.choices([1, 2, 3, 4], [0.7, 0.2, 0.06, 0.04])[0]}
        self._emit(sink, REQ, rid, ride_id=rid, lat=round(la, 6), lon=round(lo, 6), dest_lat=round(best[1], 6),
                   dest_lon=round(best[2], 6), passengers=ride["pax"], payment=pay)
        heapq.heappush(self.pending, (now + self.rng.uniform(0.3, 1.5), "match", ride))

    def match(self, sink, ride, now):
        la, lo = ride["pu"]
        d2 = (self.lat - la) ** 2 + (self.lon - lo) ** 2
        d2[~self.idle] = 1e9
        i = int(d2.argmin())
        if d2[i] > 0.045 ** 2:                              # nobody within ~5 km
            self._emit(sink, CANCEL, ride["id"], ride_id=ride["id"], lat=round(la, 6), lon=round(lo, 6), reason="no_driver")
            return
        self.idle[i] = False
        self.status[i] = "P"
        ride["drv"] = f"{self.pid}-d{i}"
        ride["tgt"] = ride["pu"]
        ride["i"] = i
        self.ride[i] = ride
        eta = dist_m(self.lat[i], self.lon[i], la, lo) / (self.speed[i] / 3.6)
        self._emit(sink, ACC, ride["id"], ride_id=ride["id"], driver_id=ride["drv"], lat=round(la, 6), lon=round(lo, 6),
                   pickup_eta_s=round(eta))

    def step_driver(self, sink, i, now):
        p = self._advance(i, now)
        r = self.ride[i]
        if r:
            near = dist_m(p[0], p[1], *r["tgt"]) < 150
            if self.status[i] == "P":
                if self.rng.random() < 0.002:               # rider cancels en route
                    self._emit(sink, CANCEL, r["id"], ride_id=r["id"], driver_id=r["drv"], lat=round(p[0], 6),
                               lon=round(p[1], 6), reason="rider_cancel")
                    self._free(i)
                elif near or self.mv[i].travelled > 6000:
                    self.status[i] = "T"; r["tgt"] = r["do"]; r["t_start"] = now; self.mv[i].travelled = 0.0
                    self._emit(sink, START, r["id"], ride_id=r["id"], driver_id=r["drv"], lat=round(p[0], 6), lon=round(p[1], 6))
            elif self.status[i] == "T":
                straight = dist_m(*r["pu"], *r["do"])
                if near or self.mv[i].travelled > 3 * straight + 2500:
                    km = max(0.3, self.mv[i].travelled / 1000 if near else straight * 1.3 / 1000)
                    mins = (now - r["t_start"]) * self.args.scale / 60
                    fare = round(C.BASE_FARE + C.PER_KM * km + C.PER_MIN * mins, 2)
                    self._emit(sink, DONE, r["id"], ride_id=r["id"], driver_id=r["drv"], lat=round(r["do"][0], 6),
                               lon=round(r["do"][1], 6), distance_km=round(km, 2), duration_min=round(mins, 1),
                               fare_final=fare, payment=r["pay"], est_km=round(straight / 1000, 2))
                    self._free(i, snap=r["do"])
        self._ping(sink, i)

    def _free(self, i, snap=None):
        self.ride[i] = None; self.status[i] = "I"; self.idle[i] = True; self.mv[i].travelled = 0.0

    # --------------------------------------------------------------------------------------------
    def run(self, sink, duration, stop):
        t_end = time.time() + duration
        last = time.time()
        tokens = 0.0
        req_acc = 0.0
        while time.time() < t_end and not stop.is_set():
            time.sleep(0.01)
            now = time.time()
            dt = now - last
            last = now
            # ride requests (Poisson-ish), modulated by the NYC hourly demand curve (local IST hour)
            hour = self.args.hour if self.args.hour >= 0 else time.localtime(now).tm_hour
            req_acc += dt * self.args.req_per_driver * self.n * self.hw[hour]
            while req_acc >= 1:
                req_acc -= 1
                self.new_request(sink, now)
            while self.pending and self.pending[0][0] <= now:
                _, _, ride = heapq.heappop(self.pending)
                self.match(sink, ride, now)
            tokens += dt * self.rate
            k = min(int(tokens), self.n)
            tokens -= k
            for _ in range(k):
                i = self.cursor
                self.cursor = (self.cursor + 1) % self.n
                self.step_driver(sink, i, now)
            sink.tick()
        sink.close()
        return self.seq


def worker(idx, args, stop_evt, q):
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    pid = f"r{args.run}-s{idx}"
    prof = json.load(open(C.PROFILE_PATH))
    net = RoadNet(C.ROADS_PATH, seed=idx)
    per_rate = args.rate / args.procs
    n = int(args.fleet / args.procs) if args.fleet else int(per_rate * args.ping_s)
    fleet = Fleet(pid, n, per_rate, net, prof, args)
    sink = Sink(pid, args.dry_run)
    if not args.dry_run:
        sink.r.hdel("rf:delivered", pid)
        sink.r.hset("rf:fleet", pid, n)
    t0 = time.time()
    fleet.run(sink, args.duration, stop_evt)
    q.put((pid, fleet.seq, sink.delivered, time.time() - t0))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rate", type=float, default=5000, help="target events/s (all processes)")
    ap.add_argument("--duration", type=float, default=600)
    ap.add_argument("--procs", type=int, default=2)
    ap.add_argument("--fleet", type=int, default=0, help="total drivers (default: rate x ping-s)")
    ap.add_argument("--ping-s", type=float, default=2.0, help="seconds between pings per driver")
    ap.add_argument("--scale", type=float, default=6.0, help="time-warp: vehicles move this many times faster")
    ap.add_argument("--req-per-driver", type=float, default=0.002, help="ride requests/s per driver at hourly weight 1.0")
    ap.add_argument("--hour", type=int, default=-1, help="force hour-of-day for the demand curve (0-23)")
    ap.add_argument("--dirty", type=float, default=0.002, help="fraction of dup/corrupt events to inject")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()
    args.run = format(int(time.time()), 'x')                 # unique per run => (pid,seq) never collides
    if not args.dry_run:                                     # fresh run => reset the QA counters
        import redis
        r = redis.Redis.from_url(C.REDIS_URL)
        r.delete("rf:delivered", "rf:fleet")
    stop, q = mp.Event(), mp.Queue()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    ps = [mp.Process(target=worker, args=(i, args, stop, q)) for i in range(args.procs)]
    t0 = time.time()
    [p.start() for p in ps]
    try:
        [p.join() for p in ps]
    except KeyboardInterrupt:
        stop.set(); [p.join() for p in ps]
    tot = seq = 0
    while not q.empty():
        pid, s, d, el = q.get(); seq += s; tot += d
        print(f"[{pid}] generated={s} unique_delivered={d} in {el:.1f}s")
    el = time.time() - t0
    print(f"TOTAL generated={seq}  ->  {seq / el:,.0f} events/s over {el:.1f}s")


if __name__ == "__main__":
    main()
