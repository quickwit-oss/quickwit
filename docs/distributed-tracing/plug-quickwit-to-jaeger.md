---
title: Plug Quickwit to Jaeger
description: A simple tutorial to use Jaeger with Quickwit backend.
icon_url: /img/tutorials/quickwit-logo.png
tags: [traces, ingestion]
sidebar_position: 2
---

In this tutorial, we will show you how Quickwit can eat its own dog food: we will send Quickwit traces into Jaeger and analyze them, which will generate new traces to analyze :)

## Start Quickwit

First, start a [Quickwit instance](../get-started/installation.md) with the OTLP service enabled:

```bash
QW_ENABLE_OPENTELEMETRY_OTLP_EXPORTER=true \
OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:7281 \
./quickwit run
```

We also set `QW_ENABLE_OPENTELEMETRY_OTLP_EXPORTER` and `OTEL_EXPORTER_OTLP_ENDPOINT` environment variables so that Quickwit will send its own traces to itself.

## Start Jaeger UI

Let's start a Jaeger v2 instance with docker. Jaeger v2 is configured with a single YAML file and is the only supported option, since Jaeger v1 is end-of-life. Here we need to inform jaeger that it should use quickwit as its backend by declaring a `jaeger_storage` backend of type `grpc`.

Create a `jaeger-config.yaml` file that points Jaeger to Quickwit's gRPC endpoint (port `7281`):

```yaml
extensions:
  jaeger_query:
    storage:
      traces: quickwit_store
  jaeger_storage:
    backends:
      quickwit_store:
        grpc:
          endpoint: host.docker.internal:7281
          tls:
            insecure: true
receivers:
  otlp:
    protocols:
      grpc:
      http:
exporters:
  jaeger_storage_exporter:
    trace_storage: quickwit_store
service:
  extensions: [jaeger_storage, jaeger_query]
  pipelines:
    traces:
      receivers: [otlp]
      exporters: [jaeger_storage_exporter]
```

Due to some idiosyncrasy associated with networking with containers, we will have to use a different approach on MacOS & Windows on one side, and Linux on the other side.

### MacOS & Windows

We can rely on `host.docker.internal` to get the docker bridge ip address, pointing to our quickwit server.

```bash
docker run --rm --name jaeger-qw \
    -p 16686:16686 \
    -v "${PWD}/jaeger-config.yaml:/etc/jaeger/config.yaml:ro" \
    jaegertracing/jaeger:2.23.0 \
    --config /etc/jaeger/config.yaml
```

### Linux

By default, Quickwit is listening to `127.0.0.1`, and will not respond to request directed
to the docker bridge (`172.17.0.1`). There are different ways to solve this problem.
The easiest is probably to use host network mode. With host networking, replace the `endpoint` in the `grpc` backend of `jaeger-config.yaml` with `127.0.0.1:7281`, then run:

```bash
docker run --rm --name jaeger-qw --network=host \
    -v "${PWD}/jaeger-config.yaml:/etc/jaeger/config.yaml:ro" \
    jaegertracing/jaeger:2.23.0 \
    --config /etc/jaeger/config.yaml
```

## Search traces in Jaeger UI

As Quickwit is indexing its own traces, you should be able to see them in Jaeger UI after 5 seconds (the time it takes for Quickwit to do its first commit).

Open the Jaeger UI at [http://localhost:16686](http://localhost:16686) and search for traces! By executing search queries, you will then see Quickwit's own traces:

- `find_traces` is the endpoint called when you search for traces in Jaeger UI, it then calls `find_trace_ids`.
- `find_traces_ids` is doing an aggregation query on spans to get unique trace IDs.
- `root_search` is Quickwit search entry point. It calls search on each split (piece of index) in parallel, in a distributed manner, or just locally if there is only one node.
- `leaf_search` is the search entry point on each node. It calls `leaf_search_single_split` on each split.
- `leaf_search_single_split` is the search entry point on a split. It will call consecutively `warmup` and `tantivy_search`.
- `warmup` is the warmup phase of the search. It prefetches data needed to execute the search query.
- `tantivy_search` is the search phase of the search. It is executing the search query at horse speeds with the [Tantivy](https://github.com/quickwit-oss/tantivy).

![Quickwit trace in Jaeger UI](../assets/images/jaeger-ui-quickwit-trace-analysis.png)

## Next steps

You are now ready for the next step: instrumenting your application and sending its traces to Quickwit. You can do it:
- In [python](send-traces/using-otel-sdk-python.md).
- And in any other language that OpenTelemetry supports.
