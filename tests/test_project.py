"""
Checks that the pieces of the project agree with each other: the same
instruments, table names and data source everywhere, and a compose file that
keeps the promises the README makes.
"""
import json
import re
from datetime import datetime
from pathlib import Path

import pytest

import run_checkpoint
from instruments import INSTRUMENTS, SYMBOLS

yaml = pytest.importorskip("yaml")

ROOT = Path(__file__).resolve().parent.parent
COMPOSE = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
SERVICES = COMPOSE["services"]
DASHBOARD = json.loads((ROOT / "dashboards/grafana/dashboards/market_live.json").read_text())


def test_quality_gate_knows_the_same_instruments_as_the_producer():
    assert sorted(run_checkpoint.KNOWN_SYMBOLS) == sorted(SYMBOLS)


def test_quality_gate_checks_a_fixed_window_of_recent_partitions():
    query = run_checkpoint.window_query(datetime(2026, 3, 10, 0, 5, 30, 250000), lookback_min=15)
    # The window crosses midnight, so the partition filter starts the day before.
    assert "event_date >= DATE '2026-03-09'" in query
    assert "event_time > TIMESTAMP '2026-03-09 23:50:30.250 UTC'" in query
    assert "event_time <= TIMESTAMP '2026-03-10 00:05:30.250 UTC'" in query
    # A window that moves with the clock gives each check different rows.
    assert "current_timestamp" not in query


def test_smoke_test_expects_the_real_number_of_instruments_and_sectors():
    smoke = (ROOT / "scripts/smoke_test.sh").read_text()
    sectors = {sector for _, _, _, sector in INSTRUMENTS}
    assert f'"x == {len(SYMBOLS)}"' in smoke
    assert f'mart_sector_performance" "x == {len(sectors)}"' in smoke


def test_every_port_listens_on_this_machine_only_by_default():
    for name, service in SERVICES.items():
        for port in service.get("ports", []):
            assert str(port).startswith("${BIND_ADDRESS:-127.0.0.1}:"), f"{name}: {port}"


def test_every_image_is_pinned_to_a_version():
    for name, service in SERVICES.items():
        image = service.get("image", "")
        if not image or image.startswith("pulse-"):
            continue  # built from this repo
        assert ":" in image and not image.endswith(":latest"), f"{name}: {image}"
    for dockerfile in ROOT.glob("**/Dockerfile"):
        for line in dockerfile.read_text().splitlines():
            if line.startswith("FROM "):
                image = line.split()[1]
                assert ":" in image and not image.endswith(":latest"), f"{dockerfile}: {image}"


def test_nothing_is_mounted_from_the_checkout():
    # Config is copied into the images, so the stack runs where Docker may not
    # read the folder the repo is in. Named volumes are fine.
    for name, service in SERVICES.items():
        for volume in service.get("volumes", []):
            assert not str(volume).startswith((".", "/", "~")), f"{name}: {volume}"


def test_default_stack_is_the_pipeline_and_the_optional_services_have_a_profile():
    default = {name for name, service in SERVICES.items() if "profiles" not in service}
    assert default == {"kafka", "kafka-init", "seaweedfs", "producer", "spark",
                       "trino", "trino-init", "grafana"}
    for name in ("airflow-webserver", "airflow-scheduler", "airflow-init", "postgres",
                 "superset", "kafka-ui"):
        assert "full" in SERVICES[name]["profiles"], name


def test_no_secret_is_written_into_the_compose_file():
    text = (ROOT / "docker-compose.yml").read_text()
    # A Fernet key is 44 base64 characters ending in "=".
    assert not re.search(r"[A-Za-z0-9_-]{43}=", text)
    for line in text.splitlines():
        if re.search(r"(PASSWORD|SECRET_KEY|FERNET_KEY|SECRET_ACCESS_KEY):", line):
            assert "${" in line, f"not taken from the environment: {line.strip()}"


def test_dashboard_panels_use_the_provisioned_data_source():
    datasource = yaml.safe_load(
        (ROOT / "dashboards/grafana/provisioning/datasources/trino.yml").read_text()
    )["datasources"][0]
    assert DASHBOARD["panels"], "the dashboard has no panels"
    for panel in DASHBOARD["panels"]:
        assert panel["datasource"]["uid"] == datasource["uid"], panel["title"]
        for target in panel["targets"]:
            # The Trino plugin reads `rawSQL` and a numeric `format`.
            assert target["rawSQL"].strip(), panel["title"]
            assert target["format"] in (0, 1), panel["title"]


def test_dashboard_only_queries_tables_that_are_registered():
    registered = set(re.findall(r"^register (\w+)", (ROOT / "trino/register_tables.sh").read_text(), re.M))
    assert registered == {"bronze_market_ticks", "silver_market_ticks", "gold_ohlc_1min"}
    for panel in DASHBOARD["panels"]:
        for table in re.findall(r"delta\.market\.(\w+)", panel["targets"][0]["rawSQL"]):
            assert table in registered, f"{panel['title']}: {table}"


def test_dashboard_queries_on_ticks_name_the_date_partition():
    # Without it Trino opens every file of the tick table on each refresh.
    for panel in DASHBOARD["panels"]:
        sql = panel["targets"][0]["rawSQL"]
        if "silver_market_ticks" in sql:
            assert "event_date >=" in sql, panel["title"]


def test_dbt_sources_are_the_registered_tables():
    sources = yaml.safe_load((ROOT / "dbt/models/staging/_sources.yml").read_text())["sources"][0]
    assert (sources["database"], sources["schema"]) == ("delta", "market")
    assert {t["name"] for t in sources["tables"]} == {
        "bronze_market_ticks", "silver_market_ticks", "gold_ohlc_1min"}


def test_spark_restarts_after_a_failure():
    # The job kills a JVM that hangs after a failure; that only works when the
    # JVM is not PID 1, and Docker only restarts a container that exits.
    spark = SERVICES["spark"]
    assert spark.get("init") is True
    assert spark.get("restart") == "unless-stopped"


def test_trino_has_time_to_start():
    # Everything that queries the lake waits for Trino to be healthy. On a busy
    # machine its plugins take more than the image's default 40 seconds to load.
    check = SERVICES["trino"]["healthcheck"]
    assert int(check["start_period"].rstrip("s")) >= 120
