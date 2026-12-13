"""In-pipeline AI: ETA + fare models (trained on NYC gold) + demand/supply surge."""
import joblib, numpy as np
from common.config import MODEL_PATH


class Scorer:
    def __init__(self, path: str = MODEL_PATH):
        m = joblib.load(path)
        self.eta, self.fare, self.k = m["eta"], m["fare"], m["k_inr_per_usd"]

    def score(self, feats: np.ndarray):
        """feats: (n,4) float32 [distance_km, hour, dow, passengers] -> (eta_min, base_fare_inr)."""
        eta = self.eta.predict(feats)
        fare = np.maximum(self.fare.predict(feats), 2.5) * self.k
        return np.maximum(eta, 2.0), fare
