import math

def dist_m(lat1, lon1, lat2, lon2) -> float:
    """Fast equirectangular distance in metres (accurate to <0.5% at city scale)."""
    dy = (lat2 - lat1) * 110540.0
    dx = (lon2 - lon1) * 111320.0 * math.cos(math.radians((lat1 + lat2) / 2))
    return math.hypot(dx, dy)
