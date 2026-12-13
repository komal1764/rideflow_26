"""Central configuration – every knob is an env var so docker-compose can override it."""
import os

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092,localhost:29093,localhost:29094")
TOPIC = os.getenv("TOPIC", "rideflow.events")
TOPIC_DLQ = os.getenv("TOPIC_DLQ", "rideflow.dlq")
PARTITIONS = int(os.getenv("PARTITIONS", "12"))
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
GROUP_WORKERS = os.getenv("GROUP_WORKERS", "rf-workers")
GROUP_ARCHIVER = os.getenv("GROUP_ARCHIVER", "rf-archiver")
ROADS_PATH = os.getenv("ROADS_PATH", "data/mumbai-main-roads.geojson")
MODEL_PATH = os.getenv("MODEL_PATH", "models/rideflow_models.joblib")
PROFILE_PATH = os.getenv("PROFILE_PATH", "data/lake/gold/nyc_profile.json")
LAKE = os.getenv("LAKE_DIR", "data/lake")

# Mumbai bounding box (from the supplied road file, with a small margin)
BBOX = (72.77, 18.87, 73.00, 19.29)  # lon_min, lat_min, lon_max, lat_max
CELL_DEG = 0.01  # ~1.1 km grid used for supply/demand/surge


def cell_of(lat: float, lon: float) -> str:
    return f"{int(lat / CELL_DEG)}:{int(lon / CELL_DEG)}"


def cell_center(cell: str):
    a, b = cell.split(":")
    return (int(a) + 0.5) * CELL_DEG, (int(b) + 0.5) * CELL_DEG


# Rate card (INR) used by the simulator for the *actual* fare
BASE_FARE, PER_KM, PER_MIN = 35.0, 13.0, 1.2
