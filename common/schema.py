"""Event contract shared by simulator, workers and tests."""
PING, REQ, ACC, START, DONE, CANCEL = (
    "DRIVER_PING", "RIDE_REQUESTED", "RIDE_ACCEPTED", "RIDE_STARTED", "RIDE_COMPLETED", "RIDE_CANCELLED",
)
TYPES = {PING, REQ, ACC, START, DONE, CANCEL}
# driver status carried in pings: I=idle, P=heading to pickup, T=on trip
REQUIRED = ("pid", "seq", "type", "ts", "lat", "lon")
