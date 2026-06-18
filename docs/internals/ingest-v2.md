# Ingest V2

Ingest V2 is the latest ingestion API that is designed to be more efficient and scalable for thousands of indexes than the previous version. It is the default since 0.9.

## Architecture

Just like ingest V1, the new ingest uses [`mrecordlog`](https://github.com/quickwit-oss/mrecordlog) to persist ingested documents that are waiting to be indexed. But unlike V1, which always persists the documents locally on the node that receives them, ingest V2 can dynamically distribute them into WAL units called _shards_. The assigned shard can be local or on another indexer. The control plane is in charge of distributing the shards to balance the indexing work as well as possible across all indexer nodes. The progress within each shard is not tracked as an index metadata checkpoint anymore but in a dedicated metastore `shards` table.

Ingest V2 flushes every WAL write from the process to the operating system before acknowledging it, so acknowledged documents survive a process crash as long as the OS and the WAL storage stay up. It does not fsync: a host failure or power loss can still lose acknowledged documents.

In the future, the shard based ingest will also be capable of writing a replica for each shard, thus ensuring a high durability of the documents that are waiting to be indexed (durability of the indexed documents is guarantied by the object store).

## Toggling between ingest V1 and V2

Variables driving the ingest configuration are documented [here](../ingest-data/ingest-api.md#ingest-api-versions).

With ingest V2, you can also activate the `enable_cooperative_indexing` option in the indexer configuration. This setting is useful for deployments with very large numbers (dozens) of actively written indexers, to limit the indexing workbench memory consumption. The indexer configuration is in the node configuration:

```yaml
version: 0.8
# [...]
indexer:
  enable_cooperative_indexing: true
```

See [full configuration example](https://github.com/quickwit-oss/quickwit/blob/main/config/quickwit.yaml).

## Time to search

The ingest API handlers (REST ingest, Elasticsearch bulk, OTLP) stamp each ingest request with the time they received it, and routers forward it to ingesters. Requests sent to the router directly over gRPC carry no timestamp, so ingesters use their own clock instead. When ingesters run with `QW_ENABLE_ARRIVAL_TIMESTAMPS=true`, they write that timestamp to the WAL on each doc. Indexers carry the earliest arrival time through the indexing pipeline and record how long it took for the docs to become searchable in `quickwit_indexing_time_to_search_seconds` when the split containing them is published.

Stamped docs use the v1 WAL record format. Enable it only once no node runs, or may be rolled back to, a version older than Quickwit 0.9.0. Those versions skip v1 records, losing the docs, and only log an `unknown mrecord header version` warning. Quickwit 0.9.0 and later read stamped docs and ignore the timestamp if they predate it.

## Differences between ingest V1 and V2

- V1 uses the `queues/` directory whereas V2 uses the `wal/` directory
- both V1 and V2 are configured with:
  - `ingest_api.max_queue_memory_usage` 
  - `ingest_api.max_queue_disk_usage` 
- but ingest V2 can also be configured with:
  - `ingest_api.replication_factor`, not working yet
- ingest V1 always writes to the WAL of the node receiving the request, V2 potentially forwards it to another node, dynamically assigned by the control plane to distribute the indexing work more evenly.
- ingest V2 parses and validates input documents synchronously. Schema and JSON formatting errors are returned in the ingest response (for ingest V1 those errors were available in the server logs only).
