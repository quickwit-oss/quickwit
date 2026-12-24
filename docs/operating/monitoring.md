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
| `cloud.availability_zone` | `availability_zone`, or the instance metadata service |
| `cloud.provider` | Instance metadata service: `aws`, `gcp`, or `azure` |
| `cloud.region` | Instance metadata service |
| `host.type` | Instance metadata service, e.g. `m8g.2xlarge` |
| `quickwit.capacity_type` | Instance metadata service: `on_demand` or `spot` |

The node identity attributes come from the node configuration when it is a local file. Otherwise, they are read from the `QW_CLUSTER_ID`, `QW_NODE_ID`, and `QW_AVAILABILITY_ZONE` environment variables. Attributes set with `OTEL_RESOURCE_ATTRIBUTES` take precedence.

### Cloud metadata detection

When `QW_DETECT_CLOUD_METADATA` is set to `true`, `quickwit run` queries the AWS, GCP, or Azure instance metadata service on startup to fill in the cloud attributes. Detection is best-effort and gives up after 1 second: attributes the metadata service does not expose are omitted. For instance, pods on EKS may be blocked from IMDS. When the metadata service is unreachable, Quickwit falls back to Linux DMI sysfs (`/sys/devices/virtual/dmi/id/`) on AWS Nitro instances to detect `cloud.provider` and `host.type`. On GKE with Workload Identity, the GKE metadata server only exposes the zone and may not accept requests during the first seconds of a pod's life, so detection is unreliable there: set `availability_zone` in the node configuration instead.
