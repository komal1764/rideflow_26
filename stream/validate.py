import math
from common.config import BBOX
from common.schema import TYPES, REQUIRED


def validate(e: dict):
    """Return None if the event is valid, else a short reason (goes to the DLQ)."""
    for k in REQUIRED:
        if k not in e or e[k] is None:
            return f"missing:{k}"
    if e["type"] not in TYPES:
        return "bad_type"
    try:
        lat, lon = float(e["lat"]), float(e["lon"])
    except (TypeError, ValueError):
        return "bad_coord"
    if math.isnan(lat) or math.isnan(lon) or not (BBOX[1] <= lat <= BBOX[3] and BBOX[0] <= lon <= BBOX[2]):
        return "out_of_bbox"
    sp = e.get("speed_kmh")
    if sp is not None and not (0 <= sp <= 140):
        return "bad_speed"
    if e["type"] != "DRIVER_PING" and not e.get("ride_id"):
        return "missing:ride_id"
    if e["type"] == "DRIVER_PING" and not e.get("driver_id"):
        return "missing:driver_id"
    return None
