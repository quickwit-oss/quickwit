---
title: Metrics
sidebar_position: 70
---

Quickwit exposes key metrics in the [Prometheus](https://prometheus.io/) format on the `/metrics` endpoint. You can use any front-end that supports Prometheus to examine the behavior of Quickwit visually.

## Cache Metrics

Quickwit exposes metrics for several cache components, including `fastfields`, `fd`, `partial_request`, `predicate`, and `searcher_split`. These metrics share the same structure. Feuer-backed partial-request and predicate caches retain Quickwit's hit/miss counters with or without a disk tier. Both memory and disk hits count as cache hits. Native Feuer metrics below provide the tier breakdown, occupancy, and eviction metrics.

| Namespace | Metric Name | Description | Type |
| --------- | ----------- | ----------- | ---- |
| `quickwit_cache_{cache_name}` | `in_cache_count` | Count of {cache_name} in cache | `gauge` |
| `quickwit_cache_{cache_name}` | `in_cache_num_bytes` | Number of {cache_name} bytes in cache | `gauge` |
| `quickwit_cache_{cache_name}` | `cache_hits_total` | Number of {cache_name} cache hits | `counter` |
| `quickwit_cache_{cache_name}` | `cache_hits_bytes` | Number of {cache_name} cache hits in bytes | `counter` |
| `quickwit_cache_{cache_name}` | `cache_misses_total` | Number of {cache_name} cache hits | `counter` |
| `quickwit_cache_{cache_name}` | `cache_evict_total` | Number of {cache_name} cache entry evicted | `counter` |
| `quickwit_cache_{cache_name}` | `cache_evict_bytes` | Number of {cache_name} cache entry evicted in bytes | `counter` |

### Feuer cache metrics

`quickwit_storage_disk_cache_startup_fallback` is a gauge with a `cache` label
(`storage`, `partial_request`, `predicate`, or `list_fields`). A value of `1` means
the cache is using memory only because disk initialization failed. A value of `0`
means no fallback occurred. Disabled caches do not emit this metric.

The `quickwit_feuer_*` metrics use a `cache` label to identify the instance: `storage`, `partial_request`, `predicate`, or `list_fields`. The table lists all metric families. Labels shown are additional to `cache`; disk metrics depend on the platform and enabled tiers.

| Metric | Type | Additional labels and values | Description |
| --- | --- | --- | --- |
| `quickwit_feuer_lookup_total` | counter | `outcome`: `memory_hit`, `disk_hit`, `callback`, `callback_error`, `miss` | Completed lookups. Lookup-only misses use `miss`. |
| `quickwit_feuer_lookup_bytes_total` | counter | `source`: `memory`, `disk`, `callback` | Payload bytes returned by successful lookups. |
| `quickwit_feuer_lookup_duration_seconds` | histogram | `outcome`: `disk_hit`, `callback`; `size_range`: `lt_100kib`, `lt_1mib`, `lt_10mib`, `lt_32mib`, `gte_32mib` | Successful lookup duration after a memory miss, including callback work. Payload-size ranges are mutually exclusive. |
| `quickwit_feuer_insert_size_bytes` | histogram | — | Payload bytes of objects submitted for insertion, before admission filters. |
| `quickwit_feuer_admission_filter_total` | counter | `tier`: `memory`, `disk`; `outcome`: `accepted`, `rejected` | Completed caller-supplied admission filter decisions. |
| `quickwit_feuer_memory_operations_total` | counter | `operation`: `insert`, `redundant`, `remove` | Internal memory-tier operations. |
| `quickwit_feuer_memory_eviction_triggering_insertions_total` | counter | — | Insertion attempts that evicted at least one entry under capacity pressure. |
| `quickwit_feuer_memory_used_bytes` | gauge | — | Cached allocation charges plus idle allocation capacity. |
| `quickwit_feuer_memory_capacity_bytes` | gauge | — | Configured memory capacity. |
| `quickwit_feuer_memory_entries` | gauge | — | Cached objects in memory. |
| `quickwit_feuer_io_buffer_pool_bytes` | gauge | `bucket`: `32 KiB`, `256 KiB`, `512 KiB`, `1 MiB`, `2 MiB`, `4 MiB`, `8 MiB`, `16 MiB`, `32 MiB`, `64 MiB`, `>64 MiB`; `status`: `idle`, `used` | Allocation bytes by size and status. |
| `quickwit_feuer_disk_lookup_total` | counter | `outcome`: `hit`, `absent`, `io_error`, `checksum_failed`, `fallthrough` | Disk-tier lookups, including buffered entries. Errors become misses. |
| `quickwit_feuer_disk_lookup_duration_seconds` | histogram | — | Successful disk-tier hit duration, including buffered copies or verified reads. |
| `quickwit_feuer_disk_chunks` | gauge | `state`: `free`, `allocated` | 1-MiB chunks. Allocated chunks include payloads, metadata, and unfinished writes. |
| `quickwit_feuer_disk_payload_bytes` | gauge | — | Indexed payload bytes, excluding metadata and padding. |
| `quickwit_feuer_disk_entries` | gauge | — | Indexed disk entries. |
| `quickwit_feuer_disk_recovered_chunks` | gauge | — | Allocated chunks restored by recovery and still reserved. |
| `quickwit_feuer_disk_eviction_triggering_insertions_total` | counter | — | Insertion attempts that evicted at least one entry under capacity pressure. |
| `quickwit_feuer_disk_batch_bytes_total` | counter | `kind`: `payload`, `chunk` | Payload and payload-chunk bytes in successfully written regions before publication. |
| `quickwit_feuer_disk_io_total` | counter | `operation`: `read`, `write`; `outcome`: `success`, `error` | Completed data-file operations. |
| `quickwit_feuer_disk_io_bytes_total` | counter | `operation`: `read`, `write` | Bytes completed by data-file operations. |
| `quickwit_feuer_disk_io_duration_seconds` | histogram | `operation`: `read`, `write`; `outcome`: `success` | Successful data-file operation duration. |
| `quickwit_feuer_disk_read_size_bytes` | histogram | — | Requested bytes per successful data-file read, excluding alignment padding. |
| `quickwit_feuer_disk_read_queue_waiters` | gauge | — | Read-piece requests waiting for I/O channel capacity. |
| `quickwit_feuer_disk_read_queue_wait_duration_seconds` | histogram | — | Channel-capacity waits ending in admission, cancellation, or queue closure. |
| `quickwit_feuer_disk_write_queue_total` | counter | `outcome`: `queued`, `queue_full`, `queue_closed`, `canceled`, `already_covered`, `redundant` | Write-queue admissions, rejections, and pre-write discards. |
| `quickwit_feuer_disk_write_queued_entries` | gauge | — | Entries waiting to start disk writes. |
| `quickwit_feuer_disk_write_pending_bytes` | gauge | — | Logical payload bytes queued, prepared, or being written. |
| `quickwit_feuer_disk_write_queue_duration_seconds` | histogram | — | Time from queue admission to dequeue. |
| `quickwit_feuer_disk_write_entries_total` | counter | `outcome`: `published`, `already_covered`, `no_capacity`, `failed`, `canceled` | Terminal outcomes of entries handled by the disk writer. |
| `quickwit_feuer_disk_written_entries_total` | counter | — | Entries in successfully written payload regions, whether published or discarded. |

Concurrent lookups for the same exact key can share one fetch, so `quickwit_feuer_lookup_total{outcome="callback"}` counts completed callers. Use object-storage GET counters to measure remote requests. The eviction counters count insertion attempts that trigger eviction, rather than the number of evicted entries.

## CLI Metrics

| Namespace | Metric Name | Description | Type |
| --------- | ----------- | ----------- | ---- |
| `quickwit` | `allocated_num_bytes` | Number of bytes allocated memory, as reported by jemalloc. | `gauge` |

## Common Metrics

| Namespace | Metric Name | Description | Labels | Type |
| --------- | ----------- | ----------- | ------ | ---- |
| `quickwit` | `write_bytes`| Number of bytes written by a given component in [`indexer`, `merger`, `deleter`, `split_downloader_{merge,delete}`] | [`index`, `component`] | `counter` |

## Indexing Metrics

| Namespace | Metric Name | Description | Labels | Type |
| --------- | ----------- | ----------- | ------ | ---- |
| `quickwit_indexing` | `processed_docs_total`| Number of processed docs by index, source and processed status in [`valid`, `schema_error`, `parse_error`, `transform_error`, `transform_abort`] | [`index`, `source`, `docs_processed_status`] | `counter` |
| `quickwit_indexing` | `processed_bytes`| Number of processed bytes by index, source and processed status in [`valid`, `schema_error`, `parse_error`, `transform_error`, `transform_abort`] | [`index`, `source`, `docs_processed_status`] | `counter` |
| `quickwit_indexing` | `available_concurrent_upload_permits`| Number of available concurrent upload permits by component in [`merger`, `indexer`] | [`component`] | `gauge` |
| `quickwit_indexing` | `ongoing_merge_operations`| Number of available concurrent upload permits by component in [`merger`, `indexer`]. | [`index`, `source`] | `gauge` |
| `quickwit_indexing` | `time_to_search_seconds`| Time elapsed between the reception of documents by the ingest API and the publication of the split containing them, when they become searchable. Recorded once per publish for the earliest newly published document. Ingest v2 only, and only when ingesters run with `QW_ENABLE_ARRIVAL_TIMESTAMPS=true`. Enable it only once no node runs, or may be rolled back to, a version older than Quickwit 0.9.0, which drops stamped docs. | [`index`, `source`] | `histogram` |

## Ingest Metrics

| Namespace | Metric Name | Description | Type |
| --------- | ----------- | ----------- | ---- |
| `quickwit_ingest` | `docs_bytes_total` | Total size of the docs ingested, measured in ingester's leader, after validation and before persistence/replication | `counter` |
| `quickwit_ingest` | `docs_total` | Total number of the docs ingested, measured in ingester's leader, after validation and before persistence/replication | `counter` |
| `quickwit_ingest` | `queue_count` | Number of queues currently active | `counter` |
| `quickwit_ingest` | `persist_subrequests_total` | Number of persist subrequests processed by the ingester, by `result` in [`success`, `failure`] and, for failures, `reason` in [`unspecified`, `wal_full`, `timeout`, `no_shards_available`, `node_unavailable`] | `counter` |
| `quickwit_ingest` | `fetch_tasks` | Number of fetch stream tasks running on the ingester | `gauge` |
| `quickwit_ingest` | `time_to_fetch_secs` | Time from a fetch stream task starting to wait for new data on its shard to reading the next batch, in seconds | `histogram` |

## Metastore Metrics

All metastore methods are monitored by the 3 metrics:

| Namespace | Metric Name | Description | Labels | Type |
| --------- | ----------- | ----------- | ------ | ---- |
| `quickwit_metastore` | `requests_total` | Number of requests | [`operation`, `index`] | `counter` |
| `quickwit_metastore` | `request_errors_total` | Number of failed requests | [`operation`, `index`] | `counter` |
| `quickwit_metastore` | `request_duration_seconds` | Duration of requests | [`operation`, `index`, `error`] | `histogram` |

Examples of operation names: `create_index`, `index_metadata`, `delete_index`, `stage_splits`, `publish_splits`, `list_splits`, `add_source`, ...

PostgreSQL-backed metastores also expose connection pool gauges:

| Namespace | Metric Name | Description | Type |
| --------- | ----------- | ----------- | ---- |
| `quickwit_metastore` | `active_connections` | Number of active PostgreSQL pool connections, including used and idle connections | `gauge` |
| `quickwit_metastore` | `idle_connections` | Number of idle PostgreSQL pool connections | `gauge` |
| `quickwit_metastore` | `acquire_connections` | Number of requests currently waiting to acquire a PostgreSQL pool connection | `gauge` |
| `quickwit_metastore` | `max_connections` | Maximum number of PostgreSQL pool connections configured per metastore node | `gauge` |

## Rest API Metrics

| Namespace | Metric Name | Description | Type |
| --------- | ----------- | ----------- | ---- |
| `quickwit` | `http_requests_total` | Total number of HTTP requests received | `counter` |

## Runtime Metrics

Runtime metrics are labeled by `runtime_type` (`main`, `blocking`, `non_blocking`). One OS thread samples runtime and task metrics every second, so Tokio saturation cannot delay the sampler itself. Tokio publishes worker busy time when workers park or perform scheduler maintenance; use rates over several minutes to smooth these updates. Sampling does not account for unfinished work: poll duration is recorded when a poll returns, and scheduling delay when a task is polled again.

| Namespace | Metric Name | Description | Labels | Type |
| --------- | ----------- | ----------- | ------ | ---- |
| `quickwit_runtime` | `tokio_worker_busy_duration_milliseconds_total` | Cumulative busy time summed over all runtime workers, in milliseconds | [`runtime_type`] | `counter` |
| `quickwit_runtime` | `tokio_worker_threads` | Number of worker threads of the runtime | [`runtime_type`] | `gauge` |
| `quickwit_runtime` | `tokio_scheduled_tasks` | Number of tasks waiting in the workers' local run queues when last sampled. Excludes the global queue and the LIFO slot | [`runtime_type`] | `gauge` |

The `tokio_worker_busy_ratio` gauge has been removed. To calculate utilization as a fraction, use:

```promql
rate(quickwit_runtime_tokio_worker_busy_duration_milliseconds_total[5m])
  / (1000 * quickwit_runtime_tokio_worker_threads)
```

Task metrics are labeled by `task`, a static snake_case actor type or role name, and by `runtime_type`. The default task name is the actor's Rust type name without its module path, in snake_case (for example, `doc_processor`). Source actors use the source implementation's type name (for example, `kafka_source`); packagers, publishers, and uploaders distinguish their pipeline roles (for example, `merge_packager`, `merge_publisher`, `merge_uploader`). Names exclude index IDs, source IDs, and other instance details. Test or externally supplied runtimes that have not been registered use `unregistered` and produce a rate-limited warning.

Each task group shares a monitor across actor instances and restarts. Monitors remain registered for the process lifetime so exported counters retain their cumulative totals. Runtime registration must precede spawning its actors; repeating a registration is harmless, but changing a runtime's label or sharing it with another runtime is rejected.

Task metrics cover the actor loop, excluding separately spawned tasks. Scheduling delay measures wake-to-poll time, not time spent in the actor mailbox. Poll duration is wall-clock time, including synchronous blocking and OS descheduling; it is not CPU time.

| Namespace | Metric Name | Description | Labels | Type |
| --------- | ----------- | ----------- | ------ | ---- |
| `quickwit_runtime` | `tokio_task_scheduled_duration_microseconds_total` | Cumulative wake-to-poll delay, excluding the initial wait before the first poll | [`task`, `runtime_type`] | `counter` |
| `quickwit_runtime` | `tokio_task_schedules_total` | Number of observed wake-to-poll intervals; multiple wakes before a poll count once | [`task`, `runtime_type`] | `counter` |
| `quickwit_runtime` | `tokio_task_poll_duration_microseconds_total` | Wall-clock time spent polling actor futures | [`task`, `runtime_type`] | `counter` |
| `quickwit_runtime` | `tokio_task_polls_total` | Number of times tasks were polled | [`task`, `runtime_type`] | `counter` |
| `quickwit_runtime` | `tokio_task_slow_polls_total` | Number of polls lasting at least 50µs | [`task`, `runtime_type`] | `counter` |
| `quickwit_runtime` | `tokio_task_idle_duration_microseconds_total` | Time tasks spent idle, waiting to be woken up by an external event | [`task`, `runtime_type`] | `counter` |

For mean scheduling delay in microseconds over a recent window, divide rates over that same window:

```promql
rate(quickwit_runtime_tokio_task_scheduled_duration_microseconds_total[5m])
  / rate(quickwit_runtime_tokio_task_schedules_total[5m])
```

## Search Metrics

| Namespace | Metric Name | Description | Type |
| --------- | ----------- | ----------- | ---- |
| `quickwit_search` | `split_search_outcome` | Number of local leaf split search outcomes by `category` (`success`, operational `error`, cache/pruning, or cancellation phase). Operational errors are classified by `error` (`create_reader`, `warmup`, `tantivy_search`, or `panic`). Retries are counted separately | `counter` |
| `quickwit_search` | `leaf_search_split_duration_secs` | Number of seconds required to run a leaf search over a single split. The timer starts after the semaphore is obtained | `histogram` |
| `quickwit_search` | `active_search_threads_count` | Number of threads in use in the CPU thread pool | `gauge` |
| `quickwit_search` | `leaf_search_warmup_budget_num_bytes` | Node-wide warmup memory budget in bytes, configured by `searcher.warmup_memory_budget` | `gauge` |
| `quickwit_search` | `leaf_search_warmup_ongoing_num_bytes` | Warmup memory currently reserved by split searches on the node, in bytes, including initial permit allocations | `gauge` |

## Storage Metrics

| Namespace | Metric Name | Description | Type |
| --------- | ----------- | ----------- | ---- |
| `quickwit_storage` | `object_storage_gets_total` | Number of objects fetched | `counter` |
| `quickwit_storage` | `object_storage_puts_total` | Number of objects uploaded. May differ from object_storage_requests_parts due to multipart upload | `counter` |
| `quickwit_storage` | `object_storage_puts_parts` | Number of object parts uploaded | `counter` |
| `quickwit_storage` | `object_storage_download_num_bytes` | Amount of data downloaded from an object storage | `counter` |
