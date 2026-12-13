"""Surge pricing – shared by the stream worker (scoring) and the API (heat-map)."""

def surge(demand_2min: float, idle_supply: float) -> float:
    """1.0x when supply covers demand; grows with the demand/supply ratio; capped at 3x."""
    ratio = demand_2min / (idle_supply + 1.0)
    return round(min(3.0, 1.0 + max(0.0, ratio - 0.5) * 0.8), 2)
