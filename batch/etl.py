"""Batch ETL – Bronze -> Silver -> Gold (DuckDB, columnar Parquet lake).

  python -m batch.etl nyc    # historical trips  -> demand profile + model training set
  python -m batch.etl live   # events archived by the streaming archiver -> ops marts

Every silver step records per-rule rejection counts in data/lake/dq_report_<src>.json
(the data-quality evidence judges ask for).
"""
import json, sys, time, pathlib, glob
import duckdb
from common.config import LAKE

L = pathlib.Path(LAKE)
MI2KM = 1.609344


def _con():
    c = duckdb.connect()
    c.execute("PRAGMA threads=4")
    return c


def nyc():
    raw = "data/raw/yellow_tripdata_2026-01.parquet"
    bronze, silver, gold = L / "bronze/nyc", L / "silver/nyc", L / "gold"
    for d in (bronze, silver, gold):
        d.mkdir(parents=True, exist_ok=True)
    c = _con()
    t0 = time.time()
    # ---- BRONZE: raw copy, + lineage column, no changes -------------------------------------
    c.execute(f"""COPY (SELECT *, current_timestamp AS _ingested_at, '{raw}' AS _source
                   FROM read_parquet('{raw}')) TO '{bronze}/trips.parquet' (FORMAT PARQUET)""")
    n_bronze = c.execute(f"SELECT count(*) FROM read_parquet('{bronze}/trips.parquet')").fetchone()[0]

    # ---- SILVER: typed, validated, deduplicated, with reject accounting ---------------------
    c.execute(f"""CREATE VIEW b AS SELECT *, tpep_pickup_datetime AS pu, tpep_dropoff_datetime AS dof,
                  epoch(tpep_dropoff_datetime - tpep_pickup_datetime)/60.0 AS dur_min
                  FROM read_parquet('{bronze}/trips.parquet')""")
    rules = {
        "pickup_not_in_month": "pu < TIMESTAMP '2026-01-01' OR pu >= TIMESTAMP '2026-02-01'",
        "dropoff_before_pickup": "dof <= pu",
        "duration_out_of_range(1-180min)": "dur_min < 1 OR dur_min > 180",
        "distance_out_of_range(0.1-60mi)": "trip_distance < 0.1 OR trip_distance > 60",
        "fare_out_of_range(2-300)": "fare_amount < 2 OR fare_amount > 300",
        "passenger_count_gt_6": "passenger_count > 6",
        "null_location": "PULocationID IS NULL OR DOLocationID IS NULL",
        "implausible_speed(>100mph)": "trip_distance / (dur_min/60.0) > 100",
    }
    report = {"source": raw, "bronze_rows": n_bronze, "rules": {}}
    for name, cond in rules.items():
        report["rules"][name] = c.execute(f"SELECT count(*) FROM b WHERE {cond}").fetchone()[0]
    keep = " AND ".join(f"NOT coalesce({v}, false)" for v in rules.values())
    c.execute(f"""COPY (
        SELECT DISTINCT VendorID, pu AS pickup_ts, dof AS dropoff_ts, greatest(coalesce(passenger_count,1),1) AS passengers,
               trip_distance*{MI2KM} AS distance_km, dur_min,
               trip_distance*{MI2KM}/(dur_min/60.0) AS speed_kmh,
               PULocationID, DOLocationID, payment_type, fare_amount, tip_amount, total_amount,
               hour(pu) AS hr, isodow(pu) AS dow
        FROM b WHERE {keep}) TO '{silver}/trips.parquet' (FORMAT PARQUET)""")
    n_silver = c.execute(f"SELECT count(*) FROM read_parquet('{silver}/trips.parquet')").fetchone()[0]
    report["imputed_null_passenger_count"] = c.execute("SELECT count(*) FROM b WHERE passenger_count IS NULL").fetchone()[0]
    report.update(silver_rows=n_silver, rejected_rows=n_bronze - n_silver,
                  reject_pct=round(100 * (n_bronze - n_silver) / n_bronze, 3), seconds=round(time.time() - t0, 1))
    (L / "dq_report_nyc.json").write_text(json.dumps(report, indent=2))

    # ---- GOLD: business-ready marts ---------------------------------------------------------
    s = f"read_parquet('{silver}/trips.parquet')"
    c.execute(f"""COPY (SELECT hr, dow, count(*) trips, avg(distance_km) avg_km, avg(dur_min) avg_min,
                  avg(speed_kmh) avg_kmh, avg(fare_amount) avg_fare FROM {s} GROUP BY ALL ORDER BY dow, hr)
                  TO '{gold}/hourly_demand.parquet' (FORMAT PARQUET)""")
    c.execute(f"""COPY (SELECT PULocationID AS zone_id, count(*) trips, avg(fare_amount) avg_fare, avg(distance_km) avg_km
                  FROM {s} GROUP BY ALL) TO '{gold}/zone_stats.parquet' (FORMAT PARQUET)""")
    # training set for the AI models (sampled, reproducible)
    c.execute(f"""COPY (SELECT distance_km, dur_min, fare_amount, hr, dow, passengers FROM {s}
                  USING SAMPLE 600000 ROWS (reservoir, 42)) TO '{gold}/train_set.parquet' (FORMAT PARQUET)""")
    # profile consumed by the simulator: hourly demand weights, distance quantiles, speed
    hourly = c.execute(f"SELECT hr, count(*) FROM {s} GROUP BY hr ORDER BY hr").fetchall()
    tot = sum(x[1] for x in hourly)
    qs = [i / 100 for i in range(1, 100)]
    dist_q = c.execute(f"SELECT quantile_cont(distance_km, {qs}) FROM {s}").fetchone()[0]
    spd = c.execute(f"SELECT median(speed_kmh) FROM {s}").fetchone()[0]
    fare_km = c.execute(f"SELECT median(fare_amount/distance_km) FROM {s} WHERE distance_km>1").fetchone()[0]
    pay = dict(c.execute(f"SELECT payment_type, count(*) FROM {s} GROUP BY 1").fetchall())
    profile = {
        "hourly_weight": [round(h[1] / tot * 24, 4) for h in hourly],   # mean = 1.0
        "dist_km_quantiles": [round(x, 3) for x in dist_q],               # p1..p99
        "median_speed_kmh": round(spd, 2),
        "median_usd_per_km": round(fare_km, 3),
        "payment_mix": {str(k): v / n_silver for k, v in pay.items()},
        "rows": n_silver,
    }
    (gold / "nyc_profile.json").write_text(json.dumps(profile, indent=2))
    print(json.dumps(report, indent=2))
    print("gold profile written ->", gold / "nyc_profile.json")


def live():
    """Archived stream Parquet -> silver (valid, deduped) -> gold (ops marts).
    Usage: python -m batch.etl live [MINUTES]   (MINUTES = only files written in the last N minutes)"""
    import os, time
    files = glob.glob(f"{L}/bronze/events/**/*.parquet", recursive=True)
    if len(sys.argv) > 2:
        cutoff = time.time() - float(sys.argv[2]) * 60
        files = [f for f in files if os.path.getmtime(f) >= cutoff]
    if not files:
        sys.exit("no archived events found (run the stack first, or raise MINUTES)")
    files = [pathlib.Path(f).as_posix() for f in files]
    silver, gold, tmp = L / "silver/events", L / "gold", L / "tmp_duckdb"
    for d in (silver, gold, tmp):
        d.mkdir(parents=True, exist_ok=True)
    c = _con()
    c.execute("PRAGMA memory_limit='4GB'")                         # spill to disk instead of dying
    c.execute(f"PRAGMA temp_directory='{pathlib.Path(tmp).as_posix()}'")
    c.execute(f"CREATE VIEW b AS SELECT * FROM read_parquet({files!r}, union_by_name=true)")
    n_b = c.execute("SELECT count(*) FROM b").fetchone()[0]
    dup = c.execute("SELECT count(*) - count(DISTINCT (pid, seq)) FROM b").fetchone()[0]
    bad = c.execute("""SELECT count(*) FROM b WHERE lat NOT BETWEEN 18.87 AND 19.29 OR lon NOT BETWEEN 72.77 AND 73.0
                       OR lat IS NULL OR lon IS NULL""").fetchone()[0]
    c.execute(f"""COPY (SELECT DISTINCT ON (pid, seq) * FROM b
                  WHERE lat BETWEEN 18.87 AND 19.29 AND lon BETWEEN 72.77 AND 73.0)
                  TO '{silver}/events.parquet' (FORMAT PARQUET)""")
    n_s = c.execute(f"SELECT count(*) FROM read_parquet('{silver}/events.parquet')").fetchone()[0]
    (L / "dq_report_live.json").write_text(json.dumps(
        {"bronze_files": len(files), "bronze_rows": n_b, "duplicates_removed": dup, "out_of_bbox_removed": bad, "silver_rows": n_s}, indent=2))
    s = f"read_parquet('{silver}/events.parquet')"
    c.execute(f"""COPY (SELECT type, count(*) n FROM {s} GROUP BY 1) TO '{gold}/live_event_mix.parquet' (FORMAT PARQUET)""")
    c.execute(f"""COPY (SELECT cast(lat/0.01 AS INT) cy, cast(lon/0.01 AS INT) cx, date_trunc('hour', to_timestamp(ts/1000.0)) AS hour_ts,
                  count(*) FILTER (type='RIDE_REQUESTED') requests, count(*) FILTER (type='RIDE_COMPLETED') completed,
                  sum(fare_final) FILTER (type='RIDE_COMPLETED') revenue
                  FROM {s} GROUP BY ALL) TO '{gold}/live_cell_hour.parquet' (FORMAT PARQUET)""")
    print(open(L / "dq_report_live.json").read())


if __name__ == "__main__":
    {"nyc": nyc, "live": live}[sys.argv[1] if len(sys.argv) > 1 else "nyc"]()
