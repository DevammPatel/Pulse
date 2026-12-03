# Pulse

[![CI](https://github.com/DevammPatel/Pulse/actions/workflows/ci.yml/badge.svg)](https://github.com/DevammPatel/Pulse/actions/workflows/ci.yml) ![python](https://img.shields.io/badge/python-3.11-blue) ![license](https://img.shields.io/badge/license-MIT-green)

A streaming lakehouse for market ticks that runs on a laptop. A producer sends
simulated NSE/BSE ticks to **Kafka**; **Spark Structured Streaming** writes them
through bronze, silver and gold **Delta Lake** tables on S3 storage; **Trino**
serves those tables to **dbt**, a **Great Expectations** quality gate and a live
**Grafana** dashboard; **Airflow** runs the batch side on a schedule.

![The Grafana dashboard: tick rate, freshness, price lines, sector turnover and the latest candles](docs/img/dashboard.png)

The ticks are simulated, because there is no free real-time tick feed for
Indian equities. Each instrument starts from its latest Yahoo Finance close
and then moves by a random walk sized to a real day's volatility. Prices and
spreads are realistic. The tick rate is a load setting, far above what these
stocks trade at, so volumes and turnover are not.

## What it does

- **One command starts it.** `make up` builds and starts the pipeline and the
  dashboard. The tables register themselves in Trino; nothing is set up by hand.
- **Each tick is stored once.** Kafka is read once, each table is written by one
  transactional streaming query, and silver drops duplicates. Over a three-hour
  run bronze and silver held the same row count for every full hour.
- **Candles are correct, not approximate.** Open and close are the first and
  last tick by event time, and a candle is written once, when its minute is final.
- **It restarts cleanly.** Stop Spark mid-batch, or let the laptop sleep, and
  it resumes from its checkpoints with no duplicate and no missing candle. The
  smoke test restarts Spark and checks exactly that. If a query fails, the
  container exits and Docker restarts it.
- **It does not fill the disk.** Kafka keeps 15 minutes of ticks, bronze and
  silver keep two hours, candles are kept for good. The Spark job trims,
  compacts and vacuums its own tables.
- **Bad data stops the batch.** The Airflow DAG runs 24 Great Expectations
  checks on the recent silver ticks before it rebuilds the dbt marts.

## Architecture

```
 producer ──▶ Kafka ──▶ Spark Structured Streaming ───────────────────────────────┐
 simulated    market.     bronze ──▶ silver ──▶ gold       + retention,           │
 ticks        ticks       (raw)     (clean)    (1-min        compaction, vacuum   │
                                               candles)                           ▼
                                                             Delta Lake on SeaweedFS (S3)
                                                                                  │
                    ┌──────────────────────── Trino ◀─────────────────────────────┘
                    │                           ▲
        ┌───────────┼──────────────┐            │ writes the marts
        ▼           ▼              ▼            │
     Grafana     Superset     Great Expectations ──▶ dbt        ◀── Airflow, every 15 min
     (live)      (ad hoc)     (quality gate)        (marts + tests)
```

| Layer | Tool | Notes |
|---|---|---|
| Ingestion | Python, `confluent-kafka` | 22 instruments, configurable rate |
| Broker | Apache Kafka 3.6 (KRaft, no ZooKeeper) | one topic, 3 partitions, 15 min retention |
| Stream processing | Spark Structured Streaming 3.5.8 | three chained queries, RocksDB state |
| Table format | Delta Lake 3.3 | bronze, silver, gold |
| Storage | SeaweedFS | S3-compatible; stands in for S3 |
| Query engine | Trino 444 | Delta connector, catalog kept in the lake |
| Transformations | dbt-trino 1.8 | 2 staging views, 3 marts, 18 tests |
| Data quality | Great Expectations 0.18 | 24 checks, run through Trino |
| Orchestration | Airflow 2.9 | optional; quality gate, then dbt |
| Dashboards | Grafana 10.4, Superset 3.1 | Grafana is live; Superset is optional |

## Measured

All on one MacBook (Apple M1, 8 GB RAM) with 4 GB given to Docker, Spark
3.5.8. "Behind" is how old the newest row is when you query the table through
Trino, sampled every 30 seconds. Each run starts on a freshly restarted Docker VM.

**Default, 2,000 ticks a second, with the dashboard open:**

| | median | worst |
|---|---|---|
| Bronze behind | 4.5 s | 12.4 s |
| Silver behind | 9.5 s | 26 s |
| A candle can be queried this long after its minute ends | about 40 s | |
| Memory, all containers | 2.8 GB | 3.0 GB |

In an earlier three-hour run at this rate, through two laptop sleeps and
three Spark restarts:

- bronze and silver held exactly the same number of ticks for every full
  hour, about 7.2 million each;
- 4,070 candles, none duplicated; the only missing minutes are the ones the
  laptop slept through;
- the lake stayed under 3 GB, with the oldest hour deleted on schedule.

**10,000 ticks a second does not hold on this machine.** The producer sends
10,000 a second without a delivery failure, and for the first ten minutes
the pipeline keeps up: bronze about 4 s behind, silver about 11 s (worst
22 s). Then Spark, near its 2 GB limit, slows down and falls behind by
minutes. That happened in all three runs longer than ten minutes. See
[Load test](#load-test).

## Quick start

You need Docker with at least 4 GB of memory, and `make`.

```bash
git clone https://github.com/DevammPatel/Pulse.git
cd Pulse
make up
```

The first build takes several minutes. The images need about 9 GB of disk,
and 3 GB more once you run dbt or the quality gate. After that, the first
candles appear about two minutes after the start.

| Service | URL | Login |
|---|---|---|
| Grafana, dashboard *Pulse — live market* | http://localhost:3000 | admin / admin |
| Trino | http://localhost:8080 | any user name |
| Spark UI | http://localhost:4040 | |
| Lake file browser | http://localhost:8888 | |

Then:

```bash
make producer-logs    # the producer reports its rate every 5 seconds
make streaming-logs   # the Spark job reports each query's rate every minute
make trino-cli        # SQL shell:  select * from gold_ohlc_1min limit 10;
make quality          # run the Great Expectations gate
make dbt-build        # build the marts and run the dbt tests
make smoke            # check the whole running stack end to end
make down             # stop, keep the data      (make clean also deletes it)
```

`make help` lists every target. Settings are in [`.env.example`](.env.example);
all of them are optional.

### Optional services

Each of these adds to the default stack.

| Command | Adds | URL | Docker memory |
|---|---|---|---|
| `make up-airflow` | Airflow: the `lakehouse_batch` DAG | http://localhost:8081 (admin / admin) | about 6 GB |
| `make up-superset` | Superset, with the Trino connection added | http://localhost:8088 (admin / admin) | about 5 GB |
| `make up-kafka-ui` | Kafka UI | http://localhost:8085 | about 5 GB |
| `make up-full` | all three | | about 8 GB |

The DAG is paused when Airflow starts. Switch it on in the UI and it runs
every 15 minutes: `quality_gate`, then `dbt_run`, then `dbt_test`.

On the 4 GB machine above, the default stack plus Airflow ran the DAG
successfully but left no headroom: during one run the Docker VM ran out of
memory and Spark was killed, then restarted and caught up on its own.

## The tables

| Table | What it holds | Kept |
|---|---|---|
| `delta.market.bronze_market_ticks` | Every Kafka record as it arrived, with topic, partition and offset | 2 hours |
| `delta.market.silver_market_ticks` | Parsed, typed, valid, de-duplicated ticks, with `spread` and `trade_value` | 2 hours |
| `delta.market.gold_ohlc_1min` | One open/high/low/close/volume candle per instrument per minute | for good |
| `delta.analytics.mart_symbol_daily` | One row per instrument per day | rebuilt by dbt |
| `delta.analytics.mart_sector_performance` | One row per sector for the latest day | rebuilt by dbt |
| `delta.analytics.mart_symbol_volatility` | Minute range and return volatility per instrument per day | rebuilt by dbt |

A tick that is not valid JSON, or has a price or size that is not positive, or
an ask below its bid, stays in bronze and is left out of silver.

## Decisions worth knowing

**Bronze, silver and gold are a chain.** Kafka is read once, into bronze.
Silver reads bronze as a stream, and gold reads silver. Each query has its own
checkpoint, so one can fail and restart without the others, and silver or gold
can be rebuilt from the table before it.

**One writer per table.** Delta on S3 is only safe when every writer to a
table lives in the same Spark driver, because S3 cannot refuse a second writer
that commits the same version. So retention, compaction and vacuum run on a
background thread of the streaming job, not from Airflow or Trino. Trino only
reads those tables and writes its own marts.

**The JSON is parsed once.** Spark's optimizer copies a `from_json` call into
every column and filter that uses one of its fields; the physical plan parsed
each payload eight times. `json_tuple` parses it once
([`transforms.py`](streaming/jobs/transforms.py)).

**De-duplication state lives in RocksDB, saved as changes.** With the default
state store, and then with RocksDB saving a full copy after every micro-batch,
saving took longer than the batch and silver fell further and further behind.
Saving only the changes fixed it. Spark is pinned to 3.5.8, not 3.5.1: under
load, 3.5.1's RocksDB store sometimes loaded the wrong version of a state file
and the candle query failed ([SPARK-47036](https://issues.apache.org/jira/browse/SPARK-47036)).

**A failed query restarts the container.** After a RocksDB out-of-memory
error the JVM once hung with every query stopped, so the container looked
healthy and did nothing. Now a failed query kills the JVM if it has not exited
in 60 seconds, the container runs with an init process so the kill reaches it,
and Docker restarts it. Silver and gold also read at most 12 files a
micro-batch, so a backlog is worked off in steps rather than in one batch big
enough to cause that error.

**Spark is tuned for one machine.** Two shuffle partitions instead of 200, one
partition to read a Delta log instead of 50, whole-stage code generation off
(it recompiled for most micro-batches; off, the job used about 9% less CPU).

**No Hive Metastore.** Trino keeps its table catalog as small files in the
lake. That removes two containers. A real deployment would use a Hive
Metastore or Glue. One cost: the catalog cannot rename, so dbt rebuilds a mart
by dropping and recreating it, and for a moment the table does not exist.

**Config is copied into images, not mounted.** The stack runs the same whether
or not Docker may read the folder the repo is in.

## Load test

To try 10,000 ticks a second, give Spark more memory and stop the dashboard:

```bash
TARGET_EPS=10000 SPARK_DRIVER_MEMORY=1g SPARK_MEM_LIMIT=2g SPARK_STATE_MEMORY_MB=256 make up
docker compose stop grafana
make streaming-logs
```

On a 4 GB Docker VM it keeps up for about ten minutes and then falls behind
(see [Measured](#measured)). It does not crash: in the longest run, 28
minutes, Spark never restarted and no data was lost; it was just minutes
late. A sustained 10,000 needs more memory and cores for Spark than this
machine can give it: set `SPARK_CORES`, `SPARK_DRIVER_MEMORY` and
`SPARK_MEM_LIMIT` to suit.

## Tests and CI

```bash
pip install -r requirements-dev.txt
make lint         # ruff
make test         # unit tests; the Spark ones are skipped without Java
make test-spark   # every test, inside the Spark image: no Java needed
make smoke        # end-to-end check of a running stack
```

- **Unit tests** cover the tick generator, the Spark logic on real Spark
  (parsing, validation, de-duplication, candles built from out-of-order
  ticks), a full round of table upkeep on a real Delta table, and that the
  compose file, dashboard, dbt sources and quality gate agree with each other.
- **The smoke test** ([`scripts/smoke_test.sh`](scripts/smoke_test.sh)) waits
  for candles, checks every table through Trino, runs the quality gate and
  `dbt build`, queries through Grafana's data source, restarts Spark, and runs
  the Airflow DAG when Airflow is up.
- **CI** runs the linter, the tests and `dbt parse`, then builds the full
  stack and runs the smoke test against it.

## Repository layout

```
ingestion/        the producer: producer.py, instruments.py
streaming/jobs/   spark_streaming_job.py   the three queries and the Spark settings
                  transforms.py            the DataFrame logic, tested on its own
                  maintenance.py           retention, compaction, vacuum
trino/            catalog, JVM settings, register_tables.sh
dbt/              staging views, marts and tests
quality/          run_checkpoint.py: the Great Expectations gate
airflow/          the image that runs dbt and the gate, and the DAG
dashboards/       grafana/ (data source and dashboard), superset/
scripts/          smoke_test.sh
tests/            unit tests
docker-compose.yml, Makefile, .env.example
```

More detail: [`dbt/README.md`](dbt/README.md), [`quality/README.md`](quality/README.md),
[`dashboards/superset/README.md`](dashboards/superset/README.md).

## Troubleshooting

| Symptom | What to do |
|---|---|
| A container keeps restarting, or `docker ps` shows fewer than you expect | Docker is out of memory. Give it more, or stop an optional service. |
| Dashboard panels say "No data" | Give it two minutes after `make up`. Then `make streaming-logs`: every query should report a rate. |
| `make quality` exits with 2 | No tick reached silver in the last 15 minutes. Is the producer running? `make producer-logs`. |
| The producer says it used fallback prices | Yahoo Finance was unreachable. The pipeline is unaffected. |
| You want to start over | `make clean && make up` |

## Known limits

- **One machine, default logins.** Every port listens on this machine only.
  `BIND_ADDRESS=0.0.0.0` opens them; change the logins in `.env` first.
- **Simulated ticks.** See the top of this page.
- **Recent ticks only.** Bronze and silver hold two hours (`RAW_RETENTION_HOURS`).
  The marts are built from the candles, which are kept.
- **A long stop loses ticks.** Kafka keeps 15 minutes. If Spark is down for
  longer, the ticks in between are gone, and it carries on from what is left.
- **2,000 ticks a second on 4 GB.** See [Load test](#load-test) for 10,000.
- **Superset has no dashboards.** It comes with the Trino connection only.

## License

[MIT](LICENSE)
