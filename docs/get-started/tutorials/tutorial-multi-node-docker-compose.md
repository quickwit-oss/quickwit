---
title: Multiple nodes with Docker Compose
description: Start a three-node Quickwit cluster on one machine with Docker Compose.
tags: [docker, self-hosted, setup]
icon_url: /img/quickwit-icon.svg
sidebar_position: 7
---

In this guide, we will start a three-node Quickwit cluster on a single machine with Docker Compose. The first node runs every service, including the metastore, while the other two nodes run the searcher service only. All three nodes share one Docker volume for index storage, so a search sent to any node can read the same splits.

You need Docker and Docker Compose installed on your machine.

:::note

This setup is for trying out a cluster locally. The index data lives in a Docker volume shared by the three containers on one machine. For a cluster spread across machines, store index data on a shared backend such as Amazon S3 or MinIO, and use a PostgreSQL metastore. See [Deployment modes](../../deployment/deployment-modes) and [Storage configuration](../../configuration/storage-config) for details.

:::

## Create the Docker Compose file

Save the following file as `docker-compose.yaml`:

```yaml title="docker-compose.yaml"
services:
  quickwit-1:
    image: quickwit/quickwit:0.9.3
    volumes:
      - ./config/node-1.yaml:/quickwit/config.yaml:ro
      - qwdata-1:/quickwit/qwdata
      - quickwit-indexes:/quickwit/shared
    ports:
      - 127.0.0.1:7280:7280
    command: ["run", "--config", "/quickwit/config.yaml"]

  quickwit-2:
    image: quickwit/quickwit:0.9.3
    volumes:
      - ./config/node-2.yaml:/quickwit/config.yaml:ro
      - qwdata-2:/quickwit/qwdata
      - quickwit-indexes:/quickwit/shared
    ports:
      - 127.0.0.1:7282:7280
    depends_on:
      - quickwit-1
    command: ["run", "--config", "/quickwit/config.yaml"]

  quickwit-3:
    image: quickwit/quickwit:0.9.3
    volumes:
      - ./config/node-3.yaml:/quickwit/config.yaml:ro
      - qwdata-3:/quickwit/qwdata
      - quickwit-indexes:/quickwit/shared
    ports:
      - 127.0.0.1:7283:7280
    depends_on:
      - quickwit-1
    command: ["run", "--config", "/quickwit/config.yaml"]

volumes:
  qwdata-1:
  qwdata-2:
  qwdata-3:
  quickwit-indexes:
```

Each node listens on port 7280 inside its container. Only the REST port is published on the host, on a different port per node, so you can reach every node from your machine. The nodes talk to each other over the Compose network on their internal ports, so the gossip and gRPC ports need no host mapping.

Each node gets its own `qwdata` volume for its caches and temporary data. The `quickwit-indexes` volume is shared by all three nodes and holds the index data.

## Create one config file per node

Create a `config` directory next to the Compose file and save one config file per node.

The first node runs all services, including the metastore. It is the seed node the others join through.

```yaml title="config/node-1.yaml"
version: 0.8
cluster_id: quickwit-docker-compose
node_id: node-1
listen_address: 0.0.0.0
enabled_services:
  - metastore
  - control_plane
  - searcher
  - indexer
  - janitor
metastore_uri: /quickwit/shared/indexes
default_index_root_uri: /quickwit/shared/indexes
```

The other two nodes run the searcher service only and point at the first node with `peer_seeds`. Docker Compose resolves the `quickwit-1` service name to the first node, and Quickwit re-resolves seed hostnames every minute.

```yaml title="config/node-2.yaml"
version: 0.8
cluster_id: quickwit-docker-compose
node_id: node-2
listen_address: 0.0.0.0
enabled_services:
  - searcher
peer_seeds:
  - quickwit-1
metastore_uri: /quickwit/shared/indexes
default_index_root_uri: /quickwit/shared/indexes
```

```yaml title="config/node-3.yaml"
version: 0.8
cluster_id: quickwit-docker-compose
node_id: node-3
listen_address: 0.0.0.0
enabled_services:
  - searcher
peer_seeds:
  - quickwit-1
metastore_uri: /quickwit/shared/indexes
default_index_root_uri: /quickwit/shared/indexes
```

:::note

`listen_address` is set to `0.0.0.0` because the default `127.0.0.1` only accepts traffic from inside the container and cannot form a cluster. With `0.0.0.0`, Quickwit advertises the container address on the Compose network. All three nodes share the same `cluster_id`, so they join one cluster. See the [node configuration](../../configuration/node-config) reference for `peer_seeds`, `advertise_address`, and the other settings used here.

:::

## Start the cluster

```bash
docker compose up -d
```

Check that the three nodes found each other:

```bash
curl -s http://localhost:7280/api/v1/cluster
```

The `ready_nodes` array should list `node-1`, `node-2`, and `node-3`. If a node is missing, give it a few seconds and try again. You can also watch the startup with `docker compose logs -f`.

## Create an index and ingest documents

Create an index with a small config file:

```yaml title="index-config.yaml"
version: 0.8
index_id: quickstart-logs
doc_mapping:
  field_mappings:
    - name: timestamp
      type: datetime
      input_formats:
        - unix_timestamp
      output_format: unix_timestamp_secs
      fast: true
    - name: severity_text
      type: text
      tokenizer: raw
    - name: body
      type: text
      tokenizer: default
  timestamp_field: timestamp
search_settings:
  default_search_fields: [body]
```

```bash
curl -XPOST http://localhost:7280/api/v1/indexes -H "content-type: application/yaml" --data-binary @index-config.yaml
```

Save a few log lines:

```json title="logs.json"
{"timestamp": 1730000000, "severity_text": "INFO", "body": "first node is up"}
{"timestamp": 1730000001, "severity_text": "ERROR", "body": "disk is almost full on node-2"}
{"timestamp": 1730000002, "severity_text": "INFO", "body": "search works from any node"}
```

Ingest them through the first node:

```bash
curl -XPOST "http://localhost:7280/api/v1/quickstart-logs/ingest?commit=force" -H "content-type: application/json" --data-binary @logs.json
```

## Search from another node

Search through the second node, on port 7282, to confirm every node serves queries against the same index:

```bash
curl "http://localhost:7282/api/v1/quickstart-logs/search?query=severity_text:ERROR"
```

The response should report one hit, the `ERROR` line. You can also open the UI of any node in your browser: [http://localhost:7280](http://localhost:7280), [http://localhost:7282](http://localhost:7282), or [http://localhost:7283](http://localhost:7283).

## Add another node

Copy the `quickwit-3` service block, give the new node its own host port, its own `qwdata` volume, and a config file with a unique `node_id` and the same `peer_seeds`. Then run `docker compose up -d` again.

## Clean up

Stop and remove the containers:

```bash
docker compose down
```

The volumes stay behind, so your index data survives a restart. To remove the data as well, run `docker compose down -v`.

Congratulations! You finished this tutorial!

To continue your Quickwit journey, check out the [deployment modes](../../deployment/deployment-modes), the [node configuration](../../configuration/node-config), or the [search REST API](../../reference/rest-api).
