# Data quality (Great Expectations)

`run_checkpoint.py` checks the recent ticks in the **silver** table and exits
non-zero when a check fails. It is the first task of the Airflow DAG, so the
dbt marts are not rebuilt on bad data.

It reads `delta.market.silver_market_ticks` through Trino, so the checks run
as SQL inside Trino and no rows are copied out.

What it checks, on the last `QUALITY_LOOKBACK_MIN` minutes (default 15):

- **Schema**: every column the marts and dashboards use is present.
- **Completeness**: `symbol`, `ltp` and `event_time` are never null.
- **Validity**: `ltp` and `bid` are above zero, `volume` is at least 1,
  `spread` is not negative, `side` is BUY or SELL, `exchange` is NSE or BSE,
  and `symbol` is one of the instruments in `ingestion/instruments.py`.
- **Consistency**: `ask >= bid` on every row.
- **Coverage**: every instrument traded in the window.

Exit codes: `0` all passed, `1` a check failed, `2` no rows in the window
(the pipeline is not running).

Run it by hand:

```bash
make quality
```

The Spark job already drops invalid ticks before they reach silver (see
`streaming/jobs/transforms.py`), so on a healthy pipeline every check passes.
The gate is there for the day that stops being true: a change to the job, a
producer sending something new, an instrument that went quiet.

Great Expectations is installed in its own virtualenv in the Airflow image
(`/opt/quality-venv`), because its dependencies clash with Airflow's.
