FROM grafana/grafana:10.4.2

# Install the Trino data source at build time, so Grafana starts without
# downloading anything.
RUN grafana cli plugins install trino-datasource 1.0.11

# The data source and the dashboard are copied in rather than mounted, so the
# stack needs no access to the checkout once it is built.
COPY provisioning/ /etc/grafana/provisioning/
COPY dashboards/ /var/lib/grafana/dashboards/
