# Dashboard provenance

`nats-server.json` and `nats-jetstream.json` are the official dashboards from
the NATS team, vendored from:

- <https://github.com/nats-io/prometheus-nats-exporter/blob/main/walkthrough/grafana-nats-dash.json>
- <https://github.com/nats-io/prometheus-nats-exporter/blob/main/walkthrough/grafana-jetstream-dash.json>

They're exported with a templated datasource input
(`${DS__NATS-PROMETHEUS}`), which plain file-based Grafana provisioning
doesn't resolve on its own. Each file here has had that placeholder replaced
with `nats-prometheus` — the fixed `uid` set on the Prometheus datasource in
`../datasources/datasource.yml` — via:

```bash
sed 's/${DS__NATS-PROMETHEUS}/nats-prometheus/g' grafana-nats-dash.json > nats-server.json
```

To pick up upstream changes, re-download the source files and re-run that
substitution; don't hand-edit the vendored JSON otherwise.
