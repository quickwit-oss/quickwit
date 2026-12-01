---
title: Run a multi-node cluster with Docker Compose
sidebar_position: 3
---

This guide shows how to run a multi-node Quickwit cluster on a single host using
Docker Compose. It is the simplest way to experiment with Quickwit's
[cluster mode](./deployment-modes.md#cluster-mode-multi-node) without provisioning
several machines or a Kubernetes cluster.

## Prerequisites

- Docker Engine 20.10+ and the Docker Compose plugin (`docker compose`).
- At least 4 GB of RAM available to Docker.

## Overview

A minimal Quickwit cluster needs three kinds of services:

- A **metastore** backed by PostgreSQL so that several nodes can share index
  metadata. The file-backed metastore cannot be shared by more than one node.
- One or more **indexer** nodes (`--service indexer`).
- One or more **searcher** nodes (`--service searcher`).

All nodes read and write index data from a shared storage backend. In this guide
we use the local filesystem mounted into every container, which is enough for a
single-host demo. For production, use Amazon S3 or another object store.

## docker-compose.yml

Save the following file as `docker-compose.yml`:

```yaml
version: "3.8"

services:
  postgres:
    image: postgres:16
    environment:
      POSTGRES_USER: quickwit
      POSTGRES_PASSWORD: quickwit
      POSTGRES_DB: quickwit
    ports:
      - "5432:5432"

  indexer:
    image: quickwit/quickwit:0.8.1
    command: ["run", "--service", "indexer"]
    environment:
      QW_CONFIG_metastore_uri: "postgres://quickwit:quickwit@postgres:5432/quickwit"
      QW_CONFIG_storage_uri: "s3://quickwit-data"
    volumes:
      - ./qwdata:/quickwit/qwdata
    depends_on:
      - postgres

  searcher:
    image: quickwit/quickwit:0.8.1
    command: ["run", "--service", "searcher"]
    ports:
      - "7280:7280"
    environment:
      QW_CONFIG_metastore_uri: "postgres://quickwit:quickwit@postgres:5432/quickwit"
      QW_CONFIG_storage_uri: "s3://quickwit-data"
      QW_CONFIG_searcher_fast_fields_cache_capacity: "1G"
    volumes:
      - ./qwdata:/quickwit/qwdata
    depends_on:
      - postgres
```

## Start the cluster

```bash
mkdir -p qwdata
docker compose up -d
```

Wait for the searcher to become ready, then check the cluster health:

```bash
curl http://localhost:7280/api/v1/health
```

You should get an `200 OK` response. The searcher serves the REST API and the
UI, and redirects requests it cannot satisfy to the indexer node.

## Ingest and search

Create an index and send a few documents through the searcher's REST API:

```bash
curl -XPOST http://localhost:7280/api/v1/indexes/my-index \
  -H 'content-type: application/json' \
  -d '{
    "version": "0.8",
    "index_config": {
      "index_id": "my-index",
      "doc_mapping": {
        "field_mappings": [
          { "name": "message", "type": "text" }
        ]
      },
      "indexing_settings": { "commit_timeout_secs": 1 }
    }
  }'
```

```bash
curl -XPOST "http://localhost:7280/api/v1/my-index/ingest" \
  -H 'content-type: application/json' \
  -d '{"message": "hello from a multi-node quickwit cluster"}'
```

```bash
curl "http://localhost:7280/api/v1/my-index/search?query=message:cluster"
```

## Add more searchers

Because the metastore is backed by PostgreSQL and the index data lives on shared
storage, you can scale the searcher tier horizontally. Add another `searcher`
service (or use `docker compose up --scale searcher=2`) and put a load balancer in
front of them.

## Tear down

```bash
docker compose down
```