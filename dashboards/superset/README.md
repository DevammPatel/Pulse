# Superset

Superset is optional: `make up-superset` (or `make up-full`) starts it. It
comes up with a **Trino Lakehouse** database connection already added
(`trino://superset@trino:8080/delta`). No charts or dashboards are shipped;
the live dashboard is the Grafana one.

Open http://localhost:8088 and log in (admin / admin unless you changed
`SUPERSET_USER` / `SUPERSET_PASSWORD` in `.env`), then:

1. **SQL Lab** → choose the *Trino Lakehouse* database → query the tables:
   ```sql
   select * from analytics.mart_sector_performance;
   select * from market.gold_ohlc_1min order by window_start desc limit 100;
   ```
   The `analytics` tables exist once dbt has run (`make dbt-build`, or the
   Airflow DAG).
2. Save a query as a **dataset** and build charts on it, for example a sector
   turnover bar chart from `mart_sector_performance`.
