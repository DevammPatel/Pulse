FROM apache/superset:3.1.0

# The Trino driver, installed at build time so Superset starts without the network.
USER root
RUN pip install --no-cache-dir "trino[sqlalchemy]==0.328.0"
COPY --chmod=755 superset_init.sh /app/superset_init.sh
USER superset

CMD ["/app/superset_init.sh"]
