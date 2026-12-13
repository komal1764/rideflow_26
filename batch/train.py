"""Train the two in-pipeline models on the NYC gold training set.

  * ETA model  : trip duration (min)  = f(distance, hour, weekday, passengers)
  * Fare model : fare (USD)           = f(...)   -> converted to INR with a calibration factor so
                 that the median NYC fare-per-km maps to Mumbai's ~INR 18/km rate card.
"""
import json, time, pathlib
import numpy as np, pandas as pd, joblib
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.metrics import mean_absolute_error
from common.config import MODEL_PATH, PROFILE_PATH, LAKE

FEATS = ["distance_km", "hr", "dow", "passengers"]


def main():
    df = pd.read_parquet(f"{LAKE}/gold/train_set.parquet")
    prof = json.load(open(PROFILE_PATH))
    k_inr = 18.0 / prof["median_usd_per_km"]
    X = df[FEATS].to_numpy(np.float32)
    cut = int(len(df) * 0.8)
    out, rep = {}, {}
    for name, col in (("eta", "dur_min"), ("fare", "fare_amount")):
        y = df[col].to_numpy(np.float32)
        m = HistGradientBoostingRegressor(max_iter=150, learning_rate=0.1, random_state=0)
        m.fit(X[:cut], y[:cut])
        rep[name + "_mae"] = round(float(mean_absolute_error(y[cut:], m.predict(X[cut:]))), 3)
        rep[name + "_baseline_mae"] = round(float(mean_absolute_error(y[cut:], np.full(len(y) - cut, y[:cut].mean()))), 3)
        out[name] = m
    t = time.perf_counter()
    for _ in range(200):
        out["eta"].predict(X[:256]); out["fare"].predict(X[:256])
    rep["batch256_predict_ms"] = round((time.perf_counter() - t) / 200 * 1000, 2)
    out["k_inr_per_usd"] = k_inr
    out["feats"] = FEATS
    pathlib.Path(MODEL_PATH).parent.mkdir(exist_ok=True)
    joblib.dump(out, MODEL_PATH)
    rep["k_inr_per_usd"] = round(k_inr, 2)
    json.dump(rep, open(f"{LAKE}/model_report.json", "w"), indent=2)
    print(rep)


if __name__ == "__main__":
    main()
