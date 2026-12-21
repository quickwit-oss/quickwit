---
title: Monitoring with Grafana
sidebar_position: 2
---

You can monitor your Quickwit cluster with Grafana.
Follow the tutorial at [Quickwit Monitoring with Grafana](../get-started/tutorials/prometheus-metrics) on how to set it up.

We provide three Grafana dashboards to help you monitor:
- [indexers performance](https://github.com/quickwit-oss/quickwit/blob/main/monitoring/grafana/dashboards/indexers.json)
- [searchers performance](https://github.com/quickwit-oss/quickwit/blob/main/monitoring/grafana/dashboards/searchers.json)
- [metastore queries](https://github.com/quickwit-oss/quickwit/blob/main/monitoring/grafana/dashboards/metastore.json)

Dashboards rely on a prometheus datasource fed with [Quickwit metrics](../reference/metrics.md).

## Screenshots

![Indexers Grafana Dashboard](../assets/images/screenshot-indexers-grafana-dashboard.png)

![Searchers Grafana Dashboard](../assets/images/screenshot-searchers-grafana-dashboard.png)

![Metastore Grafana Dashboard](../assets/images/screenshot-metastore-grafana-dashboard.png)

## OpenTelemetry resource attributes

When the OTLP exporter is enabled (`QW_ENABLE_OPENTELEMETRY_OTLP_EXPORTER=true`), Quickwit attaches the following resource attributes to its logs, metrics, and traces:

| Attribute | Source |
| --- | --- |
| `service.name` | `quickwit` |
| `service.version` | Quickwit version |
| `quickwit.cluster_id` | `cluster_id` |
| `service.instance.id` | `node_id` |
| `cloud.availability_zone` | `availability_zone` |

The node identity attributes come from the node configuration when it is a local file. Otherwise, they are read from the `QW_CLUSTER_ID`, `QW_NODE_ID`, and `QW_AVAILABILITY_ZONE` environment variables. Attributes set with `OTEL_RESOURCE_ATTRIBUTES` take precedence.
