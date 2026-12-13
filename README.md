# 🚖 RideFlow — real-time ride-hailing platform (Mumbai)

Uber-style dispatch built on the 7 hackathon layers, driven by **your three files**:

| File | How it is used |
|---|---|
| `mumbai-main-roads.geojson` | 22k road segments → vehicles **drive on real roads** (junction graph, greedy routing to pickup/drop) |
| `yellow_tripdata_2026-01.parquet` | Batch ETL → DQ report, hourly demand curve, trip-length distribution, **training set for the ETA + fare models** |
| `Saarthi_360.pdf` | Targets & scoring rubric → see the mapping table below |

```
 Simulator ──► Kafka (3 brokers, RF=3, 12 partitions) ──► Stream workers (consumer group, N copies)
 (road-aware,     acks=all, idempotent producer             validate · dedupe · enrich · AI score
  5k ev/s)                │                                       │            │
                          ├──► Archiver ► Parquet BRONZE          ▼            ▼ pub/sub
                          │              ► (batch ETL) SILVER ► GOLD     Redis (hot store)
                          ▼                                                    │
                      DLQ topic                         API (FastAPI) ◄────────┘
                                                              │  WebSocket PUSH 4×/s
                                                              ▼
                                           Browser: live map · KPIs · metrics panel · AI feed
```

## Run it
```bash
cp /path/to/yellow_tripdata_2026-01.parquet data/raw/   # only needed to re-run the ETL
pip install -r requirements.txt
make data      # batch ETL + model training (outputs already included, ~10 s to regenerate)
make up        # Kafka x3, Redis, 3 workers, archiver, API   -> http://localhost:8000
make demo      # simulator: 5,000 events/s for 10 minutes (Ctrl-C to stop)
make test      # unit + integration tests (no Docker needed)
```

## The five targets
| Target | Where / how |
|---|---|
| 5,000 ev/s × 10 min | `make demo` (`RATE`, `DURATION`, `PROCS` env vars). Generator benchmarked at 5,047 ev/s in dry-run on 2 procs. |
| End-to-end p95 < 3 s | Every event carries `ts`. Panel shows **event→Redis p95** (workers) and **event→screen p95** (measured in the browser). |
| AI scoring p95 < 500 ms | ETA + fare models scored per batch inside the worker; batch of 256 ≈ 3 ms. Panel shows live p95. |
| Kill broker / worker: no loss | `make chaos-broker`, `make chaos-worker`, then `make verify` (see below). |
| Metrics panel | events/s, consumer lag, e2e p95, AI p95, workers, duplicates, DLQ — top-right of the UI. |

### Why nothing is lost
* Topic RF=3, `min.insync.replicas=2`, unclean leader election off → one broker can die safely.
* Producer: `acks=all`, idempotent, effectively infinite retries.
* Worker commits offsets **only after** Redis + DLQ writes succeed (at-least-once).
* Replays are harmless: `SETBIT rf:seen:<pid> <seq>` — a second delivery is detected and dropped (exactly-once *effect*).
* `qa/verify_no_loss.py` compares *acked by Kafka* vs *unique processed* per producer → `PASS – no data lost`.

## AI (layer 6)
* **ETA model** and **Fare model** — HistGradientBoosting trained on 600k cleaned NYC trips
  (hold-out MAE: ETA 4.6 min vs 10.2 baseline; fare 2.8 vs 11.9 USD baseline). Fare converted to ₹ with a calibration factor.
* **Surge** — demand (requests, last 2 min) / idle supply per ~1 km cell → 1.0×–3.0×.
* Quote = model fare × surge, scored on every `RIDE_REQUESTED`. When the ride completes, quote vs actual is
  compared → live **AI quality** (MAE) on the dashboard.

## Batch ETL (layer 4) — `batch/etl.py`
`nyc`: Bronze (raw + lineage) → Silver (8 validation rules, dedupe, typed; 3.72 M → 2.51 M rows, per-rule rejects in
`data/lake/dq_report_nyc.json`; null passenger counts are imputed, not dropped) → Gold (hourly demand, zone stats, training set, simulator profile).
`live`: archived stream Parquet → Silver (dedupe + bbox check) → Gold (per-cell/hour requests, completions, revenue).

## Rubric map
Real-time pipeline → `stream/worker.py` · AI → `stream/scoring.py`, `batch/train.py` · Scale & resilience → compose (3 brokers, `--scale worker=N`), `qa/` ·
Batch & DQ → `batch/etl.py` + reports · Frontend → `api/static/index.html` (push only) · Architecture → this file · Quality → `tests/`.

## Honest notes — read before the demo
* **Stream engine**: stream ETL is Python consumer-group workers, not Spark/Flink. Chosen for sub-second latency and trivial
  kill/rebalance behaviour. Be ready to defend this, or port `process` logic to Flink/Spark Structured Streaming.
* **Tested here**: ETL, model training, simulator (incl. 5k ev/s generation), and the *real worker loop* against in-memory Kafka/Redis (`tests/`), plus API stats.
  **Not run here**: the Docker stack on real Kafka (no Docker in my sandbox) — first `make up` is your integration test; budget time for it.
* Routing is greedy (not shortest-path); if a vehicle wanders, the trip is closed after a distance cap. One-way flags are ignored.
* Kafka throughput/latency at 5k ev/s depends on your laptop: tune `--procs`, `BATCH`, worker replicas.
* UI map tiles load from CARTO/unpkg CDNs (needs internet); dots still render without tiles.
* Stretch-goal ideas (bonus 5): nearest-driver matching in the stream, Flink port, Grafana on `/api/stats`.
