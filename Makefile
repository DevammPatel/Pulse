# Pulse — shortcuts for running and checking the stack. `make help` lists them.
.PHONY: help up up-airflow up-superset up-kafka-ui up-full down clean ps logs \
        producer-logs streaming-logs topics register trino-cli \
        dbt-build dbt-run dbt-test quality lint test test-spark smoke

ALL = docker compose --profile "*"
BATCH = docker compose run --rm --build batch

help:            ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
	 awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

up:              ## Start the pipeline and the Grafana dashboard (fits in 4 GB of Docker memory)
	docker compose up -d --build
	@echo ""
	@echo "  Grafana   http://localhost:3000  (admin / admin)  -> dashboard 'Pulse — live market'"
	@echo "  Trino     http://localhost:8080"
	@echo "  Spark UI  http://localhost:4040"
	@echo "  Lake      http://localhost:8888  (file browser)"
	@echo ""
	@echo "  The first candles appear about two minutes after the start."

up-airflow:      ## Also start Airflow            http://localhost:8081 (admin / admin)
	docker compose --profile airflow up -d --build

up-superset:     ## Also start Superset           http://localhost:8088 (admin / admin)
	docker compose --profile superset up -d --build

up-kafka-ui:     ## Also start Kafka UI           http://localhost:8085
	docker compose --profile kafka-ui up -d

up-full:         ## Start everything (wants about 8 GB of Docker memory)
	docker compose --profile full up -d --build

down:            ## Stop everything, keep the data
	$(ALL) down

clean:           ## Stop everything and delete the data
	$(ALL) down -v

ps:              ## Show container status
	$(ALL) ps -a

logs:            ## Follow the logs of every service
	$(ALL) logs -f --tail=50

producer-logs:   ## Follow the producer (it reports its rate every 5 seconds)
	docker compose logs -f --tail=20 producer

streaming-logs:  ## Follow the Spark job (it reports each query's rate every minute)
	docker compose logs -f --tail=50 spark

topics:          ## Describe the Kafka topic
	docker compose exec kafka kafka-topics --bootstrap-server kafka:29092 --describe

register:        ## Register the Delta tables in Trino again (done automatically on `make up`)
	docker compose run --rm trino-init

trino-cli:       ## Open a Trino SQL shell
	docker compose exec trino trino --catalog delta --schema market

# `--build` picks up edits to the dbt models and the quality script, which are
# copied into the image. It takes a second when nothing changed.
dbt-build:       ## Build the dbt models and run their tests
	$(BATCH) 'cd $$DBT_PROJECT_DIR && dbt build'

dbt-run:         ## Build the dbt models
	$(BATCH) 'cd $$DBT_PROJECT_DIR && dbt run'

dbt-test:        ## Run the dbt tests
	$(BATCH) 'cd $$DBT_PROJECT_DIR && dbt test'

quality:         ## Run the Great Expectations checks on the recent silver ticks
	$(BATCH) '$$QUALITY_PYTHON /opt/pulse/quality/run_checkpoint.py'

lint:            ## Lint the Python code (pip install -r requirements-dev.txt)
	ruff check .

test:            ## Run the tests; the Spark ones are skipped without pyspark and Java
	pytest

test-spark:      ## Run all the tests inside the Spark image (no Java needed on your machine)
	docker compose build spark
	COPYFILE_DISABLE=1 tar c --exclude dbt/target --exclude dbt/dbt_packages --exclude dbt/logs \
	  tests streaming/jobs ingestion quality dbt trino dashboards scripts docker-compose.yml pyproject.toml | \
	docker run --rm -i --entrypoint bash pulse-spark -c '\
	  mkdir -p /work && tar x -C /work 2>/dev/null && cd /work && pip install -q pytest pyyaml && \
	  SPARK_IVY_DIR=/opt/ivy PYTHONPATH=/opt/spark/python:$$(ls /opt/spark/python/lib/py4j-*.zip) \
	  python3 -m pytest -p no:cacheprovider'

smoke:           ## Check a running stack end to end (start it with `make up` first)
	./scripts/smoke_test.sh
