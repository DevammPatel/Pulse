# dbt models (dbt-trino)

Builds the analytics marts from the 1-minute candles, through Trino.

```
delta.market.gold_ohlc_1min ────── stg_ohlc_1min ──┬── mart_symbol_daily ── mart_sector_performance
                                                   └── mart_symbol_volatility
delta.market.silver_market_ticks ─ stg_market_ticks    (a view for ad-hoc queries)
```

| Model | Schema | What it is |
|---|---|---|
| `stg_ohlc_1min` | `staging` (view) | Typed view over the candles. |
| `stg_market_ticks` | `staging` (view) | Typed view over the recent ticks. |
| `mart_symbol_daily` | `analytics` (table) | One row per symbol per day: open, high, low, close, volume, turnover. |
| `mart_sector_performance` | `analytics` (table) | One row per sector for the latest day. |
| `mart_symbol_volatility` | `analytics` (table) | One row per symbol per day: minute range and return volatility. |

The marts are built from the candles, not the ticks: candles are kept for
good, ticks only for `RAW_RETENTION_HOURS`.

## Run

```bash
make dbt-build   # build the models, then run the tests
make dbt-run     # build only
make dbt-test    # test only
```

These run dbt in the `batch` container. The Airflow DAG runs the same
`dbt run` and `dbt test` on a schedule.

## Tests

- Column tests in the `.yml` files: not-null, unique, accepted values and
  ranges, and one row per `(event_date, symbol)`.
- `tests/assert_candles_are_consistent.sql`: every candle's open and close lie
  between its low and high.
- One candle per symbol per minute (`_staging.yml`).

## Notes

- `macros/generate_schema_name.sql` makes `+schema: analytics` mean the schema
  `analytics`. dbt's default would name it `analytics_analytics`.
- The project and its packages (`dbt_utils`) are copied into the image at build
  time, so a run needs no network. After editing a model, `make dbt-build`
  rebuilds the image first.
