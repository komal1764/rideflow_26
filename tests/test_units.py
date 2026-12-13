import numpy as np
from common.pricing import surge
from stream.validate import validate
from stream.scoring import Scorer


def ev(**k):
    e = dict(pid="p", seq=1, type="DRIVER_PING", ts=1, lat=19.07, lon=72.87, driver_id="d1"); e.update(k); return e


def test_validate():
    assert validate(ev()) is None
    assert validate(ev(lat=0, lon=0)) == "out_of_bbox"
    assert validate(ev(type="NOPE")) == "bad_type"
    assert validate(ev(speed_kmh=900)) == "bad_speed"
    assert validate(ev(type="RIDE_REQUESTED")) == "missing:ride_id"
    assert validate({"pid": "p"}).startswith("missing")


def test_surge_monotonic_and_capped():
    assert surge(0, 10) == 1.0 and surge(2, 10) == 1.0
    assert surge(20, 5) > surge(10, 5) > 1.0
    assert surge(1000, 0) == 3.0


def test_scorer_latency_and_sanity():
    import time
    s = Scorer()
    X = np.array([[2, 9, 3, 1], [12, 18, 5, 2]] * 128, dtype=np.float32)
    t = time.perf_counter(); eta, fare = s.score(X); ms = (time.perf_counter() - t) * 1000
    assert ms < 500 and fare[1] > fare[0] and eta[1] > eta[0]
