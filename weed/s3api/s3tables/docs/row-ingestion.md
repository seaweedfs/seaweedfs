# Direct row ingestion into S3 Tables

**Proposal for [SeaweedFS #13266](https://github.com/seaweedfs/seaweedfs/issues/13266).** Implement `PutRows` and `GetChannel` on the S3 gateway. A successful put means the entire batch has passed validation and SeaweedFS can recover it after a gateway or worker failure. An Iceberg reader sees the rows when a background worker commits a snapshot. A client retry after a lost response may submit the same rows twice. Replaying one accepted batch inside SeaweedFS must append it exactly once. [AWS ingestion lifecycle](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-putrows-how-it-works.html)

```mermaid
flowchart LR
    p["PutRows"] --> v["Authorize, verify checksum and validate all rows"]
    v --> w["Write immutable replicated batch"]
    w --> a["Publish batch reference on the channel entry"]
    a --> ok["200 acceptedRows"]
    a --> worker["Worker groups batches by table and partition"]
    worker --> files["Parquet files and Iceberg manifests"]
    files --> commit["Publish snapshot and committed watermark on the catalog entry"]
    commit --> readers["Iceberg readers"]
    status["GetChannel"] --> state["Read channel head and catalog watermark"]
```

## Gateway and SDK contract

Register two literal routes in `weed/s3api/s3api_tables.go` behind its S3 Tables service matcher and SigV4 authentication. Stream the put body into its decoder. The generic REST adapter constructs JSON control-plane requests and would lose the binary payload. Both operations take the `tableArn` query parameter (SDK member `tableARN`) and optional `channelId`, defaulting to `default`. Reject other channels. The SDK uses its PutRows endpoint rules for both operations, including account-prefixed hosts in some configurations and the signing name `s3tables`. Test explicit SeaweedFS endpoints and collision with ordinary S3 objects named `tables/rows` and `tables/channel`. [Botocore service model](https://github.com/boto/botocore/blob/ee1f982476896c5209d3009bb68a543dcd9f0e64/botocore/data/s3tables/2018-05-10/service-2.json) · [Endpoint rules](https://github.com/boto/botocore/blob/ee1f982476896c5209d3009bb68a543dcd9f0e64/botocore/data/s3tables/2018-05-10/endpoint-rule-set-1.json)

| Operation | Request and authorization | Successful response |
| --- | --- | --- |
| `POST /tables/rows` | Raw body, required `x-amz-payload-format` of `JSON` or `AVRO`, required payload checksum. Require **all four** table grants `GetTableData`, `PutTableData`, `GetTableMetadataLocation` and `UpdateTableMetadataLocation`, each in the `s3tables:` namespace. | HTTP 200 with `acceptedRows` equal to the complete batch count. The first accepted batch creates the channel. |
| `GET /tables/channel` | Empty body. Require `s3tables:GetChannel` on the same table. Before first admission return `NotFoundException`. | HTTP 200 with `state` and `approximateNumberOfBufferedRows`. Include modeled `errorCode` and `errorMessage` for an actionable failure. |

Use the S3 Tables JSON error envelope. The API model describes `BadRequestException` for malformed inputs and exceeded payload limits, 403 for denied access, 404 for missing resources, 429 for throttling and 5xx for service failures. Return a row number and field path when available. Keep payload values out of errors and logs. The operational guide also describes additional states and errors, including schema-validation and state-conflict errors. Pin SDK/CLI fixtures and capture ambiguous cases against AWS before freezing their exact wire codes. [PutRows API](https://docs.aws.amazon.com/AmazonS3/latest/API/API_s3Buckets_PutRows.html) · [GetChannel API](https://docs.aws.amazon.com/AmazonS3/latest/API/API_s3Buckets_GetChannel.html) · [AWS troubleshooting](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-putrows-monitoring.html)

**Table identity.** SeaweedFS currently constructs table ARNs with a namespace/name suffix. AWS models a single table-ID component. Accept existing SeaweedFS ARNs and add a stable ID alias resolvable within the owning bucket. Populate an ID-to-catalog-entry lookup on create, repair it lazily for older tables and verify the resolved entry’s UUID and owner on every lookup. Rename updates the lookup. Delete/recreate allocates a new incarnation. Evaluate existing IAM and table resource policies against the resolved resource, including explicit denies, for either spelling. Return a usable ARN through table discovery and test passing it directly from `GetTable` to the unmodified SDK. [Current ARN builder](https://github.com/seaweedfs/seaweedfs/blob/9ff48ab88/weed/s3api/s3tables/utils.go)

## Decode and validate before admission

Resolve the current Iceberg metadata through the authorized catalog entry. Support Iceberg v2 and v3 tables with a defined schema. Reject Lance tables, Iceberg v1 and Iceberg table-level encryption. Treat object-storage encryption separately. Cache immutable validators by tenant, table UUID and schema ID, with a bounded cache for Avro writer-schema fingerprints. Cache partition evaluators separately by spec ID. At admission recheck the generation used for validation. [AWS table prerequisites](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-putrows-setting-up.html)

| Boundary | Required behavior |
| --- | --- |
| Transport | Verify SDK checksum headers or trailers over the payload at the SDK-defined framing layer. Cover CRC32, CRC32C, CRC64NVME, SHA1 and SHA256. Enforce 50 MiB independently on received payload, expanded HTTP body and decoded data. Bound allocations before decompression. Accept identity or gzip. Reject stacked HTTP and Avro compression. |
| JSON | Decode UTF-8 NDJSON, one object per LF-delimited row. Allow a final LF. Reject BOM, blank lines, CRLF, outer whitespace, duplicate keys, unknown fields and case mismatches. Preserve number lexemes until target-type conversion for integer bounds and exact decimal scale. Recurse through structs, lists and maps using Iceberg field IDs. |
| Avro | Read one nonempty object container with its embedded writer schema. Require nonempty blocks. Support null, deflate and snappy codecs. Resolve each writer field recursively by explicit `field-id`, otherwise `iceberg-field-name`, otherwise exact name. Reject unmapped fields, unsupported unions, incompatible logical types and trailing containers. Ignore writer defaults and table name mappings. |
| Defaults and ranges | An absent field takes its Iceberg write-default, otherwise null if optional. Reject an absent required field lacking a default. Explicit null is valid only for an optional field. Enforce timestamp precision and zone, fixed length, decimal precision, collection element nullability and map key rules. Include format-specific fixtures for variant, geometry, geography and unknown types. Gate admission on the worker being able to encode every accepted type. |
| Partition and schema limits | Compute partition tuples with the pinned Iceberg transforms. Limit distinct tuples per request to 1,000 and formatted partition values to 1,024 characters. Apply the documented partition-type restrictions, depth limit of 32, schema-size and metadata-file limits. |

The PutRows API and SDK model specify 500,000 rows per request, while the AWS quotas page lists 100,000. Use 500,000 as the provisional parser ceiling. Test both boundaries with small records and record the observed service behavior before claiming conformance. Keep tenant throughput limits independently configurable. [Payload formats](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-putrows-payload-formats.html) · [JSON mappings](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-putrows-json.html) · [Avro mappings](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-putrows-avro.html) · [Quotas](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-regions-quotas.html)

## Durable admission and filer layout

Use a dedicated per-table write-ahead log (WAL) for the first implementation. Keep admission off the table's catalog entry. Every catalog writer compares the entry's whole extended-attribute map ([`snapshotExtended`](https://github.com/seaweedfs/seaweedfs/blob/9ff48ab88/weed/s3api/s3tables/filer_ops.go)), so a write per put would make Iceberg REST commits, maintenance and the row worker's own commit retry against every admission. Split the state by how often it changes:

| Entry | Changes | Holds |
| --- | --- | --- |
| Table catalog entry | Once per snapshot or DDL | Iceberg pointer, channel incarnation, fence state, and the committed watermark `{sequence, cumulative rows, cumulative bytes}` |
| Channel entry in the private ingest root | Once per admission or group of admissions | Channel generation and state, admitted head `{sequence, cumulative rows, cumulative bytes}`, oldest unpaged admission time, and a bounded ring of recent batch references |

Buffered rows and bytes are head minus watermark. Neither side ever decrements a counter, so the worker's commit never touches the channel entry and admission never touches the catalog entry.

SeaweedMQ is a candidate for high-throughput ingress. A broker acknowledgment alone cannot establish which table generation admitted a batch. Adopting MQ as the WAL would require replicated durability at acknowledgment, retention until snapshot commit, replayable offsets, and a fenced handoff between broker and catalog. Benchmark that alternative if channel-entry contention limits small puts.

```text
private ingest root / <owner> / <table-uuid> / <incarnation> /
    channel                    channel entry: generation, state, head, recent batch ring
    batches/<batch-id>         validated payload and pinned decoding contract
    pages/<first>-<last>       immutable batch references for a paged sequence range
Iceberg warehouse root /
    data/...                   Parquet files grouped by partition
    metadata/...               Iceberg metadata JSON, manifest lists and manifests
table catalog entry            Iceberg pointer plus channel incarnation, fence and watermark
```

**Durability.** Carry every durability setting on the request itself, not in `filer.conf`. That file is shared by the whole cluster, and an operator's later edit could weaken a path this design relies on. Take the ingest collection and replication from S3 gateway settings, defaulting to the cluster's default replication.

| Write | Request setting |
| --- | --- |
| Batch data | Set `collection` and `replication` on `AssignVolumeRequest`. Request values override the path rule and placement overlay ([`detectStorageOption`](https://github.com/seaweedfs/seaweedfs/blob/9ff48ab88/weed/server/filer_server_handlers_write.go)). Upload with `?fsync=true`, which the volume server forwards to every replica ([`store_replicate.go`](https://github.com/seaweedfs/seaweedfs/blob/9ff48ab88/weed/topology/store_replicate.go)). Volume writes are not fsynced by default. |
| Batch entry | `CreateEntry` with `fsync`, which makes the filer wait for a durable store write ([`filer.WithSyncWrite`](https://github.com/seaweedfs/seaweedfs/blob/9ff48ab88/weed/server/filer_grpc_server.go)). |
| Channel entry admission | `CreateEntry` with `condition` `IF_ENTRY_EQUAL` against the entry as read, plus `fsync`. This is the same compare-and-swap as an update, but durable. `UpdateEntryRequest` has no fsync field. |

Only the LevelDB stores (`leveldb`, `leveldb2`, `leveldb3`) check the sync flag, because they buffer writes by default. Transactional remote stores make a write durable according to their own commit settings. Stores such as Redis depend on their persistence configuration. List the stores that qualify, test the default store, and refuse to enable a channel on a filer whose store cannot meet the requirement.

1. Reserve request memory and tenant admission capacity. Decode into bounded memory or encrypted temporary storage. Finish validation, checksum and partition accounting for the **whole** request. Discard a bad batch even when its last row fails.
2. Write an immutable batch with UUID, incarnation, schema/spec IDs, row count, integrity hash, codec version and the pinned schema/spec definitions needed to replay. Store the validated input with deterministic normalization rules, or a versioned field-ID representation if that benchmarks better. Fail admission when the durability requirements above cannot be met. Encrypt the log and temporary files under the table's effective tenant/key policy.
3. Conditional on the channel entry's generation, an `open` state and the head that was read, append the batch reference to the ring and advance the head's sequence and cumulative counts in one durable conditional write, as above. The first admission creates the channel entry exclusively. Return HTTP 200 only after this write is durable. A losing producer rereads the entry and retries with its already-written batch. A gateway resolving an ambiguous result looks for its batch ID in the ring or pages before retrying internally. A new client request gets a fresh ID.
4. When the ring passes half its bound, the admitting gateway writes the oldest references to `pages/<first>-<last>`, then trims them from the ring and records the paged-through sequence in a second mutation. Page content is a deterministic function of the ring, so two gateways paging the same range write identical files. When the ring is full, throttle with 429 until paging catches up. Paging runs in gateways, so ingestion keeps accepting rows while workers are down. Group concurrent small admissions into one mutation where useful, returning each response only after its own reference is published. Bound the staging lifetime and reclaim batches no ring or page references after in-flight writers have expired.

Store the private ingest root outside client-accessible bucket paths and ordinary warehouse orphan scans. Include both private objects and the authoritative catalog state in consistent backups. Carry table encryption through Parquet, manifests and temporary objects. For SSE-KMS, verify scoped service access to generate and decrypt keys before enabling admission for that table. A later key failure retains admitted batches for retry. [AWS encryption requirements](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-putrows-setting-up.html)

## Worker, catalog fence and replay

**Reuse the in-tree MQ writer.** [`topic_table_copy.go`](https://github.com/seaweedfs/seaweedfs/blob/9ff48ab88/weed/worker/tasks/iceberg/topic_table_copy.go) already copies MQ topics into Iceberg tables. It writes Parquet with field IDs, builds append snapshots through `commitWithRetry` and runs one writer per topic under a filer lock ([`topictable.LockKey`](https://github.com/seaweedfs/seaweedfs/blob/9ff48ab88/weed/mq/topictable/layout.go)). Factor its Parquet, manifest and append-commit code into a shared writer that takes a source of ordered, pinned row batches, and implement PutRows and MQ topics as two sources. The two differ in where the exactly-once mark lives. Topictable records offsets in the snapshot summary ([`OffsetsProperty`](https://github.com/seaweedfs/seaweedfs/blob/9ff48ab88/weed/mq/topictable/offsets.go)). Once maintenance leaves an ancestry without that map, the copier must refuse to add rows. PutRows keeps its watermark on the catalog entry, which no snapshot rewrite or expiry can drop. Move topictable to the same catalog watermark as a follow-up.

Add the row-ingest source as a worker job alongside `weed/worker/tasks/iceberg`. Detect work from channels whose head is above the committed watermark. A notification can wake the worker early. Retain periodic reconciliation after restart. Hold a per-table filer lock so one worker does the work. The lock only avoids wasted work. Correctness comes from the commit condition below, so neither lock nor claim is written to the catalog entry. Parallelize encoding across partitions, bound open Parquet writers and spill within a tenant quota. Use the table maintenance target size and an oldest-batch deadline, initially 60 seconds, so quiet partitions become visible. This is a healthy-cluster design target. Measure the age of the oldest accepted row through commit. Existing Iceberg compaction handles small files. [Iceberg worker](https://github.com/seaweedfs/seaweedfs/tree/9ff48ab88/weed/worker/tasks/iceberg) · [AWS visibility and file sizing](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-putrows-how-it-works.html)

Read references forward from the watermark through pages and the ring. Take a contiguous range of whole batches. Write uniquely named Parquet files with Iceberg field IDs and partition values, compute file metrics, then stage manifests and an append snapshot using the latest parent. Preserve v3 sequence and row-lineage requirements. In the snapshot summary record the channel incarnation and sequence range for diagnostics. Publish the metadata pointer **and** the new watermark in one conditional catalog-entry mutation, checking the incarnation, parent metadata version and previous watermark. A concurrent compatible writer can win the parent compare, in which case rebase the append on its snapshot and reuse valid data files. Retain staged files until the range commits or a new attempt replaces them, and reconcile abandoned attempts before orphan cleanup.

| Failure point | Recovery |
| --- | --- |
| Gateway dies before publishing the reference | No admission occurred. Reclaim unreferenced batches. |
| Gateway loses the reply after admission | Worker consumes the durable reference. A client retry may legitimately append a second copy. |
| Worker dies after writing Parquet or staging metadata | The watermark still precedes the range. Another worker can finish or rebuild the attempt. Only the winning pointer makes files visible. |
| Snapshot commit succeeds but its reply is lost | Reread the authoritative watermark. A covered range is complete even if subsequent snapshots have been compacted or expired. |
| A stale worker resumes after losing its lock | Its commit names a previous watermark that no longer matches and is rejected. |

**Every catalog writer goes through one mutation.** Several writers update the catalog entry directly rather than through `mutateCatalogRecord` ([handlers](https://github.com/seaweedfs/seaweedfs/blob/9ff48ab88/weed/s3api/s3tables/handler_table.go)):

- the S3 Tables handlers, including `UpdateTable`, which the [Iceberg REST commit](https://github.com/seaweedfs/seaweedfs/blob/9ff48ab88/weed/s3api/iceberg/handlers_commit.go) calls;
- the maintenance worker's `updateTableMetadataXattr` in [`filer_io.go`](https://github.com/seaweedfs/seaweedfs/blob/9ff48ab88/weed/worker/tasks/iceberg/filer_io.go), used by `commitWithRetry` for compaction, expiry and the topic copier;
- the planning index writer in `planning_index.go`;
- the job status writer in `job_status.go`.

Export one catalog-entry mutation from `s3tables` that enforces the fence below, move every writer onto it, and add a test that fails when code outside it writes `ExtendedKeyMetadata`. Enable ingestion only after every writer is on it.

**Fence.** AWS blocks schema changes and other writers' `UpdateTableMetadataLocation` and Iceberg REST commits while accepted rows are uncommitted ([setting up](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-putrows-setting-up.html)). Follow that rule rather than classifying metadata changes:

| Writer | While rows are pending |
| --- | --- |
| Row-ingest worker | Commits, as described above. |
| Internal maintenance (compaction, expiry, manifest and planning-index writes) | Commits. These code paths never change schema, spec, location or format, and the row worker rebases on them. They are identified by the code path that calls the mutation, not by inspecting the metadata. |
| Every external commit: Iceberg REST, `UpdateTableMetadataLocation`, schema and spec changes, register, rename, root move | Runs the closing handshake. Fails with a conflict if rows remain pending. |
| Delete or replace | Closes the channel as `deleting`, discards the incarnation's pending batches with the table, and reports the channel `deleted` or not found afterward. |

Closing handshake for an external commit:

1. Mark the catalog fence `closing` with the requester and an expiry.
2. Set the channel entry `closed` and bump its generation. Every admission in flight now fails its compare and returns a retryable 409.
3. If the head is above the watermark, reopen the channel and the fence, and fail the commit. Otherwise apply the commit conditional on the fence still being `closing` and the watermark unchanged.
4. Reopen the channel and the fence. A handshake that dies is reopened once its expiry passes.

The handshake closes admissions for milliseconds per external commit. With a sustained producer, the table is never drained and external commits keep failing, as on AWS. Add a drain operation that keeps the channel closed until the worker reaches the head, runs the requested change and reopens. Producers see 409 until then and retry. AWS pages disagree on whether external engines may commit during ingestion ([how it works](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-putrows-how-it-works.html) says Athena and EMR can), so capture actual AWS behavior before freezing this rule. Allowing compatible external appends would be a later relaxation. A deleted or recreated name can never receive a previous incarnation's rows. Preserve channel state across permitted renames and unrelated attribute updates.

## Operations and delivery

`GetChannel` reads the channel entry's state and head, and the catalog watermark, then reports buffered rows as the difference. In the pinned service model the public states are `active` and `failing` and the actionable codes are `kms_key_disabled`, `kms_access_denied` and `kms_key_not_found`. The AWS troubleshooting guide also lists `failed`, `deleting`, `deleted` and `internal_error`. Verify them with a versioned SDK/service fixture before exposing them. Record transient retries, blocked workers, terminal operational failures, handshakes and drain progress in admin status. Never age out uncommitted batches to clear a backlog. Throttle new requests before admission when tenant bytes, table lag, ring occupancy or concurrent validation exceed capacity. Reserve worker capacity to drain existing admissions.

An ingesting table commits a snapshot about once a minute, roughly 1,440 a day. Enable snapshot expiry by default for tables with a channel and alert well before the 45 MB metadata-file limit AWS documents. Each put makes at least two filer mutations (batch, channel entry), plus paging, and each one is published to every metadata subscriber such as S3 gateways and `filer.sync`. Track accepted/rejected rows, pending bytes and age, admission and commit latency, channel and catalog compare retries, WAL replication failures, Parquet sizes, KMS errors, metadata size and recovery time. Keep per-table detail in admin inspection to bound metric cardinality.

**First version.** Iceberg v2 tables, JSON and Avro (null and deflate codecs), primitive and nested types, CRC32/CRC32C/CRC64NVME checksums, no table encryption, ARNs as SeaweedFS issues them today, and an explicit per-table enable. Later: v3 types including variant, geometry and geography, snappy, SHA checksums, SSE-KMS, the table-ID ARN alias, and the remaining channel states.

1. **First contributor task:** capture signed boto3 and CLI requests for both operations at an endpoint override. Add table-driven router, payload/checksum and response fixtures in `test/s3tables`, including missing permissions and invisible channels. Pin the model above. This task runs independently of worker implementation. If the SDK rejects today's namespace/name ARNs before sending, move the table-ID alias into the first version.
2. **Build the validator and admission path.** Exercise JSON and Avro equivalents, renamed fields addressed by ID, omission versus null, gzip/trailer checksums, nesting and size boundaries, unsupported tables, a malformed final row and tenant isolation. Kill a gateway or volume replica on each side of admission. Confirm the entire acknowledged batch survives. Fill the ring with workers stopped and confirm paging keeps admission open.
3. **Factor the shared writer and connect the fence.** Move the topic copier onto the shared writer first and keep its tests green. Then start PutRows on a real Iceberg v2 table and verify typed rows, defaults, partitions and file field IDs through an independent DuckDB or Spark reader. Cover the crash points above, two gateways, competing workers, a REST commit racing admission, the closing handshake and drain, schema/spec changes, table recreation and recovery. Verify zero duplicate rows under worker replay and the documented duplicate behavior on client resubmission.
4. **Measure before rollout.** Compare tiny puts, large NDJSON and Avro batches, gzip, hot tables and high partition fan-out with multiple producers. Report rows/s, MiB/s, peak memory, private-log bytes, admission p50/p99, time to query visibility, file-size distribution, catalog commits per million rows, maintenance commit retries under ingestion and filer metadata events per put. Test worker outage, restart and catch-up while other tenants continue ingesting. Enable by table after verifying replica loss, mixed-version fencing and cleanup. On rollback stop new admissions and drain with capable workers.
