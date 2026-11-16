# Airflow, plus dbt and Great Expectations for the tasks it runs.
# Build from the repo root:  docker build -f airflow/Dockerfile .
FROM apache/airflow:2.9.2-python3.11

USER root

# dbt and Great Expectations each get their own virtualenv. Installed next to
# Airflow they fight over shared dependencies; apart, each resolves cleanly
# and Airflow keeps the versions it was tested with.
COPY airflow/requirements-dbt.txt airflow/requirements-quality.txt /tmp/
RUN python -m venv /opt/dbt-venv \
    && /opt/dbt-venv/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt \
    && python -m venv /opt/quality-venv \
    && /opt/quality-venv/bin/pip install --no-cache-dir -r /tmp/requirements-quality.txt \
    && ln -s /opt/dbt-venv/bin/dbt /usr/local/bin/dbt

# The project is copied in rather than mounted, so the image runs the same on
# any machine and dbt can write its target/ folder whoever owns the checkout.
COPY --chown=airflow:root dbt/ /opt/pulse/dbt/
COPY --chown=airflow:root quality/ /opt/pulse/quality/
COPY --chown=airflow:root airflow/dags/ /opt/airflow/dags/

USER airflow

# Fetch dbt's packages at build time, so a run never needs the network.
RUN cd /opt/pulse/dbt && dbt deps --profiles-dir .

ENV DBT_PROJECT_DIR=/opt/pulse/dbt \
    DBT_PROFILES_DIR=/opt/pulse/dbt \
    QUALITY_PYTHON=/opt/quality-venv/bin/python
