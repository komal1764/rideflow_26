.PHONY: data up demo load chaos-broker chaos-worker verify down test
data:         ## batch ETL on NYC trips + train the in-pipeline models (needs data/raw/*.parquet)
	python -m batch.etl nyc && python -m batch.train
up:           ## start Kafka x3, Redis, 3 workers, archiver, API  -> http://localhost:8000
	docker compose up -d --build
demo: up      ## 5,000 events/s for 10 minutes
	RATE=5000 DURATION=600 docker compose --profile load up simulator
load:         ## same, detached
	RATE=5000 DURATION=600 docker compose --profile load up -d simulator
chaos-broker: ## kill a Kafka broker mid-load, restart it 30 s later
	bash qa/chaos.sh broker
chaos-worker: ## kill a stream worker mid-load
	bash qa/chaos.sh worker
verify:       ## zero-loss proof: every delivered (pid,seq) is in Redis exactly once
	docker compose run --rm --no-deps api python -m qa.verify_no_loss
batch-live:   ## Bronze->Silver->Gold on events archived from the live stream
	docker compose run --rm --no-deps api python -m batch.etl live
test:
	python -m pytest -q tests
down:
	docker compose --profile load down -v
