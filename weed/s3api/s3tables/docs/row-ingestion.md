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

Resolve the current Iceberg metadata through the authorized catalog entry. Support Iceberg v2 and v3 tables with a defined schema. Reject Lance tables, Iceberg v1 and Iceberg table-level encryption. Treat object-storage encryption separately. Cache immutable validators by tenant, table UUID and schema ID, with a bounded cache for Avro writer-schema fingerprints. Key each compiled partition evaluator by tenant, table UUID, schema ID and partition spec ID. Both IDs are table-local, and the evaluator binds source fields and types from the schema. At admission recheck the generation used for validation. [AWS table prerequisites](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-putrows-setting-up.html)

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
| Channel entry in the private ingest root | Staging reservation, admission and paging | Channel generation and state, admitted head `{sequence, cumulative rows, cumulative bytes}`, oldest unpaged admission time, a bounded set of staging reservations, and a bounded ring of recent batch references |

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
| Batch and page data | Set `collection` and `replication` on `AssignVolumeRequest`. Request values override the path rule and placement overlay ([`detectStorageOption`](https://github.com/seaweedfs/seaweedfs/blob/9ff48ab88/weed/server/filer_server_handlers_write.go)). Upload with `?fsync=true`, which the volume server forwards to every replica ([`store_replicate.go`](https://github.com/seaweedfs/seaweedfs/blob/9ff48ab88/weed/topology/store_replicate.go)). Volume writes are not fsynced by default. |
| Immutable batch and page entries | `CreateEntry` with `fsync`, which makes the filer wait for a durable store write ([`filer.WithSyncWrite`](https://github.com/seaweedfs/seaweedfs/blob/9ff48ab88/weed/server/filer_grpc_server.go)). |
| Channel reservations, admission and page trims | `CreateEntry` with `condition` `IF_ENTRY_EQUAL` against the entry as read, plus `fsync`. This is the same compare-and-swap as an update, but durable. `UpdateEntryRequest` has no fsync field. |

**WAL retention.** Require non-expiring chunks and filer entries for the channel, batches and pages. Today zero TTL can inherit a path rule at both volume assignment and entry creation. Add a request-level requirement checked inside each filer operation after policy resolution: fail the operation if effective TTL is positive. Require support from every serving filer before enabling ingestion. Confirm non-expiring placement and durable entry creation before publishing a reference. This also covers policy changes between chunk allocation and entry creation. [TTL resolution](https://github.com/seaweedfs/seaweedfs/blob/9ff48ab88/weed/server/filer_server_handlers_write.go#L322-L328) · [Entry storage defaults](https://github.com/seaweedfs/seaweedfs/blob/9ff48ab88/weed/server/filer_grpc_server.go#L749-L758)

Only the LevelDB stores (`leveldb`, `leveldb2`, `leveldb3`) check the sync flag, because they buffer writes by default. Transactional remote stores make a write durable according to their own commit settings. Stores such as Redis depend on their persistence configuration. List the stores that qualify, test the default store, and refuse to enable a channel on a filer whose store cannot meet the requirement.

1. Reserve request memory and tenant admission capacity. Decode into bounded memory or encrypted temporary storage. Finish validation, checksum and partition accounting for the **whole** request. Discard a bad batch even when its last row fails.
2. Before upload, reserve a fresh batch ID on the channel entry using a durable conditional write. Record the incarnation, generation, unique reservation token and recovery deadline. Reserve only in the open generation validated for this request. Bound outstanding reservations by count and bytes. Create the private channel record exclusively if needed, using the table's current fence epoch. It becomes visible to GetChannel only after the first admission. Write the immutable encrypted batch at its unique path, including UUID, schema/spec IDs and definitions, row count, checksum and decoding version.
3. Publish by consuming that exact reservation, appending its reference to the ring and advancing the head and cumulative counts in **one durable channel-entry compare-and-swap**. Require the original incarnation and generation, open state, and the observed head. A head conflict retries only while the reservation remains valid. Cleanup may revoke an overdue reservation by competing on the same entry. Delete staged data only after revocation wins. Once revoked, the old token can never publish, even if the upload finishes late. Restage under a fresh ID after validating against the current generation. Sweep late orphan writes after revocation. If publication wins, cleanup of the reservation cannot remove the admitted batch. Return 200 only after durable publication. On an ambiguous reply, reconcile the batch ID against the ring and published pages before retrying internally. A new client submission receives a new ID.
4. Above half ring capacity, page the oldest fixed-size prefix to an immutable sequence-range file. Write its bytes and filer entry with the durability and retention requirements above. On retry, verify the incarnation, exact sequence range and digest of an existing page against the ring. On missing data, mismatch or uncertain durability, keep the ring references. Once verified, conditionally trim that exact prefix and advance the paged-through sequence in **one durable channel mutation**. Readers use pages through that boundary and the ring thereafter. A crash before the trim leaves the ring authoritative. A crash after the trim leaves a durable page. Throttle new admissions with 429 when the ring is full, and allow a gateway to finish paging on a full ring, including after restart. Group compatible admissions to amortize channel-entry writes.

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

1. Use durable conditional writes for every catalog and channel transition below. Acquire the catalog fence by compare-and-swap from open to closing. Allocate a strictly increasing per-incarnation epoch E for **each attempt**, including repeated requests by the same principal. Persist E, requester and deadline. Retain the last epoch when reopening.
2. On the channel entry, conditionally close admissions for E and bump the admission generation. Record E even for a table with no accepted batch. Retain completed epochs there too: closing for E is allowed only from an older epoch, or as an idempotent retry of closed(E). It cannot close a channel already reopened at E. An old-generation publisher must revalidate before it can obtain a fresh reservation.
3. Read the head from closed(E). With pending rows, abort the DDL. Otherwise publish the requested catalog change and move the fence to releasing(E) in the same durable catalog compare-and-swap, conditional on closing(E), the same incarnation, parent version and committed watermark. A normal abort also takes closing(E) to releasing(E). Expiry recovery must win that same transition before reopening admissions. A delayed requester then fails its publication compare even if a later requester has started.
4. Finish releasing(E) by setting the channel open at E with the current catalog schema/spec generation, then CAS the catalog from releasing(E) to open at E. If recovery interrupted the close before step 2, install the open-at-E mark even on an older or absent channel entry. This fences delayed close messages. A release retry may acknowledge an already-open E and must leave a newer epoch untouched. Start the next attempt only after the catalog is open. Recover a crash in releasing(E) by completing this sequence.

Admissions resume when the close attempt releases its epoch. With a sustained producer, the table is never drained and external commits keep failing, as on AWS. A drain operation owns its own epoch, keeps the channel closed until the worker reaches the head, and uses the same guarded publication and release. Producers see 409 until then and retry. AWS pages disagree on whether external engines may commit during ingestion ([how it works](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-putrows-how-it-works.html) says Athena and EMR can), so capture actual AWS behavior before freezing this rule. Allowing compatible external appends would be a later relaxation. A deleted or recreated name can never receive a previous incarnation's rows. Preserve channel state across permitted renames and unrelated attribute updates.

## Operations and delivery

`GetChannel` reads the catalog watermark first, then the authoritative channel head for that incarnation. Subtract cumulative committed rows from cumulative admitted rows. A concurrent commit can make this estimate briefly high. Retry on an incarnation change, stale head behind the watermark, or regressing cumulative counters. Return the modeled missing-channel response before first admission or after deletion. In the pinned service model the public states are `active` and `failing` and the actionable codes are `kms_key_disabled`, `kms_access_denied` and `kms_key_not_found`. The AWS troubleshooting guide also lists `failed`, `deleting`, `deleted` and `internal_error`. Verify them with a versioned SDK/service fixture before exposing them. Record transient retries, blocked workers, terminal operational failures, handshakes and drain progress in admin status. Never age out uncommitted batches to clear a backlog. Throttle new requests before admission when tenant bytes, table lag, ring occupancy or concurrent validation exceed capacity. Reserve worker capacity to drain existing admissions.

An ingesting table commits a snapshot about once a minute, roughly 1,440 a day. Enable snapshot expiry by default for tables with a channel and alert well before the 45 MB metadata-file limit AWS documents. Each put incurs reservation, batch and publication writes, plus amortized paging, and each one is published to every metadata subscriber such as S3 gateways and `filer.sync`. Track accepted/rejected rows, pending bytes and age, admission and commit latency, channel and catalog compare retries, WAL replication failures, Parquet sizes, KMS errors, metadata size and recovery time. Keep per-table detail in admin inspection to bound metric cardinality.

**First version.** Iceberg v2 tables, JSON and Avro (null and deflate codecs), primitive and nested types, all five SDK checksums through the gateway's existing header and trailer verification (`parseRequestBodyChecksum`, `chunked_reader_v4.go`), no table encryption, ARNs as SeaweedFS issues them today, and an explicit per-table enable. Later: v3 types including variant, geometry and geography, snappy, SSE-KMS, the table-ID ARN alias, and the remaining channel states.

1. **First contributor task:** capture signed boto3 and CLI requests for both operations at an endpoint override. Add table-driven router, payload/checksum and response fixtures in `test/s3tables`, including missing permissions and invisible channels. Pin the model above. This task runs independently of worker implementation. If the SDK rejects today's namespace/name ARNs before sending, move the table-ID alias into the first version.
2. **Build the validator and admission path.** Exercise JSON and Avro equivalents, renamed fields addressed by ID, omission versus null, gzip/trailer checksums, nesting and size boundaries, unsupported tables, a malformed final row and tenant isolation. Kill a gateway or volume replica on each side of admission. Confirm the entire acknowledged batch survives. Fill the ring with workers stopped and confirm paging keeps admission open.
3. **Factor the shared writer and connect the fence.** Move the topic copier onto the shared writer first and keep its tests green. Then start PutRows on a real Iceberg v2 table and verify typed rows, defaults, partitions and file field IDs through an independent DuckDB or Spark reader. Cover the crash points above, two gateways, competing workers, a REST commit racing admission, the closing handshake and drain, schema/spec changes, table recreation and recovery. Verify zero duplicate rows under worker replay and the documented duplicate behavior on client resubmission.
4. **Measure before rollout.** Compare tiny puts, large NDJSON and Avro batches, gzip, hot tables and high partition fan-out with multiple producers. Report rows/s, MiB/s, peak memory, private-log bytes, admission p50/p99, time to query visibility, file-size distribution, catalog commits per million rows, maintenance commit retries under ingestion and filer metadata events per put. Test worker outage, restart and catch-up while other tenants continue ingesting. Enable by table after verifying replica loss, mixed-version fencing and cleanup. On rollback stop new admissions and drain with capable workers.

### Failure-injection checks for admission and fencing

| Interleaving | Expected observation |
| --- | --- |
| Two tables reuse schema ID 0 and spec ID 0 with different transforms. Alternate requests through one warm gateway. | Each table's partition tuples match an independent Iceberg evaluator and filtered scans return all eligible rows. |
| Set a short TTL rule on the WAL root, including a rule change between volume assignment and entry creation. Pause the worker beyond that TTL. | Writes resolving to a positive TTL fail before acknowledgment. Already acknowledged rows and their references survive and flush on restart. |
| Suspend a gateway after upload, let cleanup revoke and delete its staging object, then resume it. Repeat with publication winning first. | The stale token cannot publish. In the reverse order cleanup preserves the admitted batch. |
| Stop the worker, fill the ring, and power-cycle storage immediately before and after a durable trim. Retry with a corrupted or incomplete page. | Every accepted sequence remains recoverable exactly once. A mismatched page cannot authorize a trim. |
| Pause DDL A after closing. Let recovery release A, then pause DDL B from the same principal after acquiring a new epoch. Resume A, including its delayed close and reopen messages. | A cannot publish or alter B's fence. A successful put during the interval is committed against its validated schema. |
| Interleave admission and commit between the two GetChannel reads, then delete and recreate the table between reads. | Every reported count is nonnegative and belongs to one incarnation. |
