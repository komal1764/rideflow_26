"""Road network built from mumbai-main-roads.geojson.

Vehicles follow the real polylines; at every junction they pick the next road (random cruising,
or greedy-towards-target when carrying a ride). Roads are fragmented LineStrings, so junctions
are found by matching endpoints in a ~110 m spatial hash.
"""
import json, math, random
import numpy as np
from common.geo import dist_m

HOTSPOTS = [  # (lat, lon, weight) – demand centres of Mumbai
    (18.9398, 72.8355, 1.0), (18.9930, 72.8300, 1.0), (19.0650, 72.8680, 1.3), (19.1197, 72.8468, 1.4),
    (19.0896, 72.8656, 0.9), (19.1176, 72.9060, 0.8), (19.2307, 72.8567, 0.8), (19.0178, 72.8478, 1.1),
    (19.0860, 72.9080, 0.8), (19.0330, 72.8650, 0.6),
]
G = 0.001


class RoadNet:
    def __init__(self, path: str, seed: int = 0):
        self.rng = random.Random(seed)
        g = json.load(open(path))
        self.xy, self.cum, self.len, self.name = [], [], [], []
        for f in g["features"]:
            c = f["geometry"]["coordinates"]
            if len(c) < 2:
                continue
            a = np.array([[p[1], p[0]] for p in c], dtype=np.float64)  # lat, lon
            dy = np.diff(a[:, 0]) * 110540.0
            dx = np.diff(a[:, 1]) * 111320.0 * np.cos(np.radians(a[:-1, 0]))
            seg = np.hypot(dx, dy)
            if seg.sum() < 5:
                continue
            self.xy.append(a)
            self.cum.append(np.concatenate([[0.0], np.cumsum(seg)]))
            self.len.append(float(seg.sum()))
            self.name.append(f["properties"].get("name") or "")
        self.n = len(self.xy)
        self.len = np.array(self.len)
        # endpoint spatial hash
        self.grid = {}
        for i, a in enumerate(self.xy):
            for end, p in ((0, a[0]), (1, a[-1])):
                self.grid.setdefault((int(p[0] / G), int(p[1] / G)), []).append((i, end))
        # demand-weighted road sampling
        mids = np.array([a[len(a) // 2] for a in self.xy])
        w = np.zeros(self.n)
        for la, lo, wt in HOTSPOTS:
            d = np.hypot((mids[:, 0] - la) * 110.5, (mids[:, 1] - lo) * 105.0)  # km
            w += wt * np.exp(-(d / 3.0) ** 2)
        self.hot_cdf = np.cumsum((0.02 + w) * self.len)
        self.hot_cdf /= self.hot_cdf[-1]
        self.uni_cdf = np.cumsum(self.len) / self.len.sum()

    # ---- geometry -----------------------------------------------------------------------------
    def point_at(self, ri: int, d: float):
        a, cum = self.xy[ri], self.cum[ri]
        i = min(max(int(np.searchsorted(cum, d, "right")) - 1, 0), len(a) - 2)
        s = cum[i + 1] - cum[i]
        t = 0.0 if s <= 0 else min(max((d - cum[i]) / s, 0.0), 1.0)
        lat = a[i, 0] + (a[i + 1, 0] - a[i, 0]) * t
        lon = a[i, 1] + (a[i + 1, 1] - a[i, 1]) * t
        hd = math.degrees(math.atan2((a[i + 1, 1] - a[i, 1]) * math.cos(math.radians(lat)), a[i + 1, 0] - a[i, 0])) % 360
        return float(lat), float(lon), hd

    def sample_road(self, hot: bool = True) -> int:
        cdf = self.hot_cdf if hot else self.uni_cdf
        return int(np.searchsorted(cdf, self.rng.random()))

    def sample_point(self, hot: bool = True):
        ri = self.sample_road(hot)
        d = self.rng.random() * self.len[ri]
        return ri, d, *self.point_at(ri, d)[:2]

    # ---- routing --------------------------------------------------------------------------------
    def _candidates(self, ri: int, end: int):
        p = self.xy[ri][-1 if end == 1 else 0]
        gi, gj = int(p[0] / G), int(p[1] / G)
        out = []
        for di in (-1, 0, 1):
            for dj in (-1, 0, 1):
                for (rj, e) in self.grid.get((gi + di, gj + dj), ()):
                    if rj == ri:
                        continue
                    q = self.xy[rj][-1 if e == 1 else 0]
                    if dist_m(p[0], p[1], q[0], q[1]) < 35:
                        out.append((rj, e))
        return out

    def next_road(self, ri: int, end: int, target=None):
        """Vehicle reached `end` (0=start,1=finish) of road ri. Return (new_road, new_dir, start_d)."""
        cands = self._candidates(ri, end)
        if not cands:                                   # dead end -> U-turn
            return ri, -1 if end == 1 else 1, (self.len[ri] if end == 1 else 0.0)
        if target is not None and self.rng.random() < 0.88:
            best, bs = None, 1e18
            for rj, e in cands:
                far = self.xy[rj][0 if e == 1 else -1]
                s = dist_m(far[0], far[1], target[0], target[1])
                if s < bs:
                    best, bs = (rj, e), s
            rj, e = best
        else:
            rj, e = self.rng.choice(cands)
        return rj, (1 if e == 0 else -1), (0.0 if e == 0 else float(self.len[rj]))


class Mover:
    """A vehicle riding the network."""
    __slots__ = ("ri", "dr", "d", "travelled")

    def __init__(self, ri, d, dr=1):
        self.ri, self.d, self.dr, self.travelled = ri, d, dr, 0.0

    def advance(self, net: RoadNet, meters: float, target=None):
        self.travelled += meters
        guard = 0
        while meters > 0 and guard < 200:
            guard += 1
            L = net.len[self.ri]
            room = (L - self.d) if self.dr == 1 else self.d
            if meters < room:
                self.d += self.dr * meters
                return
            meters -= room
            end = 1 if self.dr == 1 else 0
            self.ri, self.dr, self.d = net.next_road(self.ri, end, target)

    def pos(self, net: RoadNet):
        return net.point_at(self.ri, self.d)
