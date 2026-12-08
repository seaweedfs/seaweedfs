# Hybrid search for S3 Vector Buckets

**Proposal for [SeaweedFS #13273](https://github.com/seaweedfs/seaweedfs/issues/13273).** Let an application submit an embedding, text such as an error code, or both to `QueryVectors`. Store searchable text as ordinary vector metadata. Build one Lance inverted index per configured field. Run both searches against one dataset version and one metadata predicate, then combine their results in the Rust engine. A successful write must be visible to the next query even when the maintenance worker is stopped.

## How a write becomes searchable

```mermaid
flowchart LR
    put["PutVectors"] --> rows["Committed Lance rows"]
    rows -->|uncovered fragments| worker["Plugin worker batches text"]
    worker -->|append| delta["New BM25 segment"]
    base["Existing BM25 segments"] --> bm["Text ranking"]
    delta --> bm
    rows -->|scan uncovered text| bm
    rows -->|ANN plus uncovered vectors| vec["Vector ranking"]
    bm --> rrf["RRF"]
    vec --> rrf
    rrf --> hits["Hybrid top K"]
```

For an active field, an acknowledged write enters the text ranking immediately through the uncovered-row scan. When the worker publishes a segment, the manifest moves those fragments into indexed coverage. Each query uses one snapshot and one metadata filter for both rankings. Existing segment files stay in place. A text-only caller can take the BM25 results directly.

## Public contract

| Request inputs | Ordering | Optional output with `returnScores: true` |
| --- | --- | --- |
| `queryVector` | Existing vector distance, ascending | Omit `scores` |
| `queryTexts` | Sum of matching fields’ BM25 scores, descending | `scores.bm25Scores[]`, each with `metadataKey` and `score` |
| Both | Reciprocal Rank Fusion (RRF) of the vector list and the combined text list | `scores.fused`, BM25 entries for matched fields, and `scores.vectorDistance` for vector-list members |

`returnMetadata` and `returnDistance` control the existing top-level fields independently. Keep genuine zero distances distinguishable from absent distances. Convert Lance squared L2 to Euclidean distance exactly once for both distance outputs. A text-only request has no query vector from which to compute distance. Capture AWS fixtures for the top-level `distance` of a lexical-only hybrid hit and for text-only `distanceMetric` before fixing their wire representation. [QueryVectors API](https://docs.aws.amazon.com/AmazonS3/latest/API/API_S3VectorBuckets_QueryVectors.html) · [QueryScores](https://docs.aws.amazon.com/AmazonS3/latest/API/API_S3VectorBuckets_QueryScores.html) · [Multi-field ranking](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-vectors-querying-full-text-and-vector-search.html)

For example, an SDK client looking for a controller fault can use the following request. A record with a matching code but a distant embedding can enter through the text list. The tenant predicate applies to both lists.

```python
client.query_vectors(
    vectorBucketName="manuals",
    indexName="passages",
    queryVector={"float32": embedding},
    queryTexts=[
        {"metadataKey": "title", "text": "controller reset"},
        {"metadataKey": "body", "text": "E1234"},
    ],
    filter={"tenant": {"$eq": "north"}},
    topK=10,
    returnScores=True,
)
```

**Configuration.** Accept `metadataConfiguration.textSearchConfigurations` on `CreateIndex`. Each entry names a distinct `metadataKey` and an optional `language`. `UpdateMetadataConfiguration` takes exactly one of `add` or `delete`, each containing `textSearchConfigurations`, and returns `indexArn`. `GetIndex` reports each field’s language when configured and its `BUILDING` or `ACTIVE` status. An analyzer change requires removing and re-adding the field. While any field is building, another configuration update returns HTTP 409 `ConflictException`. Other active fields and ordinary vector queries continue serving. Validate configuration changes as a batch. [Configuration lifecycle](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-vectors-configuring-full-text-search.html) · [UpdateMetadataConfiguration API](https://docs.aws.amazon.com/AmazonS3/latest/API/API_S3VectorBuckets_UpdateMetadataConfiguration.html)

**Validation and permissions.** Require at least one search input. Check dimension whenever a vector is supplied, including when text is also present. Limit both configured and queried fields to 10, key length to 1–63 characters, query text to 1–1,024 characters per entry, and `topK` to 1–10,000. Reject duplicate query fields, unknown or removed fields, invalid combinations and filtering on a non-filterable key with HTTP 400 `ValidationException`. Reject a query targeting any building field as a whole and verify the precise AWS error in the SDK fixtures. Apply the index’s metadata limits on ingest, including the enhanced-mode limits of 100 KB total, 40 KB filterable and 2 KB per filterable string value. The existing gateway caps *all* filterable metadata at 2 KB and needs a boundary test for the correction. [QueryText](https://docs.aws.amazon.com/AmazonS3/latest/API/API_S3VectorBuckets_QueryText.html) · [S3 Vectors limits](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-vectors-limitations.html)

Authorize `s3vectors:QueryVectors` on the resolved index. Also require `s3vectors:GetVectors` when the request supplies text, uses a filter, or requests metadata. Do this on every page, before field-status lookup or execution. `returnScores` alone adds no permission. Apply `s3vectors:UpdateMetadataConfiguration` to changes made through the public API, including requests from the admin tools. Exercise both ARN and bucket/index addressing with explicit deny policies. [Query permissions](https://docs.aws.amazon.com/AmazonS3/latest/API/API_S3VectorBuckets_QueryVectors.html) · [Update permissions](https://docs.aws.amazon.com/AmazonS3/latest/API/API_S3VectorBuckets_UpdateMetadataConfiguration.html)

**Index mode decision.** AWS requires an `ENHANCED` index for text search. SeaweedFS deliberately closed the index-mode proposal because its queries already prefilter. Treat every SeaweedFS index as enhanced: report `indexMode: ENHANCED` from `GetIndex`, accept an explicit `queryMode: ENHANCED`, and reject `queryMode: CLASSIC` on any query, as AWS does for an `ENHANCED` index. This lets users add searchable fields to existing data without migrating a bucket. Document this compatibility boundary alongside the feature. AWS buckets created before 30 September 2026 default to `CLASSIC`, and the AWS guide tells those users to call `UpdateIndexMode` before configuring text search, so clients following it will send that call. Accept `UpdateIndexMode` to `ENHANCED` as a no-op that returns success. Reject a change to `CLASSIC`, and a `CreateIndex` that asks for `CLASSIC`, with HTTP 400 `ValidationException`. Accept `CreateIndex` with `indexMode: ENHANCED` or no mode. Pin the exact request shapes and error codes in the SDK fixtures. The gateway takes no `indexMode` today, so this is new handler work. [SeaweedFS #12333](https://github.com/seaweedfs/seaweedfs/issues/12333) · [AWS index modes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-vectors-indexes.html)

## Storage, writes and recovery

### Filer layout

Each S3 vector index occupies one Lance dataset under `/buckets/<bucket>/vector/<index>/` in the default filer namespace. The tree shows a dataset after its vector index has been built. The last two entries illustrate successive batches published by the proposed BM25 worker. [Filer layout integration test](https://github.com/seaweedfs/seaweedfs/blob/20854b3a6/test/s3vectors/s3vectors_test.py#L157) · [Lance table format](https://lance.org/format/table/)

```text
/buckets/manuals/vector/repair-guides/      # catalog record in directory attributes
├── data/
│   └── <data-file>.lance                  # columnar data for many passages
├── _versions/
│   └── <version>.manifest                 # schema, live fragments and index coverage
├── _transactions/                         # Lance commit records
├── _deletions/                            # row deletion masks, when present
└── _indices/
    ├── <vector-segment-uuid>/             # vector index files
    ├── <text-segment-uuid-1>/             # proposed BM25 postings for the body field
    └── <text-segment-uuid-2>/             # further postings for the same field
```

The catalog record holds index settings such as dimension and distance metric. Each passage is a row with a key, embedding and user metadata. Its original text lives in the metadata column. The worker indexes a derived text column and publishes segment coverage in a new manifest. A key lookup or search result can then retrieve the passage from its row. [Catalog creation](https://github.com/seaweedfs/seaweedfs/blob/20854b3a6/weed/s3api/s3vectors/handlers.go) · [Row schema](https://github.com/seaweedfs/seaweedfs/blob/20854b3a6/seaweed-vector/crates/server/src/service.rs)

For chunk-backed files, the filer entry records the chunk references and volume servers store those chunks as needles. Many passages share a Lance file, which can span multiple needles. [SeaweedFS blob architecture](https://github.com/seaweedfs/seaweedfs/wiki/Blob-Store-Architecture)

### Field configuration and write visibility

Keep the public JSON metadata as the source for reads, filters and rebuilding. For each searchable key, allocate an internal field ID and a nullable UTF-8 column with a generated name. Persist its key, analyzer version, build generation and state in Lance schema metadata. Use the dataset manifest as the authority for field status. The gateway catalog continues to own index identity and creation recovery. Include the initial configurations in the existing create-nonce/retry check. For subsequent `GetIndex` calls, read the current configurations from the engine. A missing engine response must never look like a successful empty configuration.

Project a string directly. Tokenize a list of strings as one document for that field, delimiting elements so adjacent words cannot join. A missing field, empty list or value of another supported metadata type contributes no terms. Replacing a string with a number removes its old match while retaining the number for `GetVectors`. Use the same tokenizer for builds, fresh rows and queries. The standard analyzer lowercases Unicode words, and tokens longer than 255 bytes are skipped. Test the 255/256-byte boundary and the ten documented languages, especially CJK segmentation, before advertising analyzer parity. Use an explicit tokenizer mapping because Lance defaults can differ. [Ingest semantics](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-vectors-ingesting-full-text-data.html) · [Language codes](https://docs.aws.amazon.com/AmazonS3/latest/API/API_S3VectorBuckets_TextSearchConfiguration.html)

| Event | Commit and read behavior |
| --- | --- |
| Put or upsert | Extend the existing key-based `merge_vectors` batch with projections for every active or building field. Commit key, vector, JSON and projections together. If a schema change races a write, require the same field generation at commit or retry from current metadata. Existing Lance merges can rebase across column adds. Fence these commits against schema changes, or mark rebased fragments as uncovered and derive their text from the canonical JSON during reads until repaired. |
| Delete | Use the existing row deletion. Both branches and any uncovered-fragment scan honor the pinned manifest’s deletion masks. A deleted or superseded row contributes neither a hit nor a duplicate vote. |
| Add a field | Commit the build intent and generation before dispatching work. The worker projects existing rows, builds the inverted index and verifies complete projection coverage against the latest live fragments. Publish `ACTIVE` with a conditional manifest commit. Concurrent writes either contribute valid projections or enter the verified catch-up path. |
| Rebuild, compact or remove | Build a replacement generation while the prior generation serves. Atomically switch after verification. For removal, first withdraw the field from the visible configuration, then reclaim its index and column after readers release the old version. Re-adding the same key gets a fresh generation. |
| Compact, sort or purge the table | The existing `compact`, `sort` and `purge` worker jobs rewrite fragments, so coverage keyed by fragment ID must survive them. Otherwise every rewritten row becomes uncovered and each text query scans it until a rebuild finishes. `compact` and `purge` call Lance `compact_files`, which remaps the dataset's indexes to the new row addresses. The feasibility prototype must confirm the inverted index survives that remap, and the job must carry the field's coverage across in the same commit. `sort` commits an `Overwrite` that drops every index and leaves the index jobs to rebuild them. Skip automatic sorts of a table with searchable fields. An explicit sort follows the rebuild path at a new generation, and its queries scan unindexed rows until the backfill publishes. Run each job between two indexing batches and compare against the live-row oracle. [Sort job](https://github.com/seaweedfs/seaweedfs/blob/20854b3a6/seaweed-worker/crates/lance/src/jobs/sort.rs) · [Purge job](https://github.com/seaweedfs/seaweedfs/blob/20854b3a6/seaweed-worker/crates/lance/src/jobs/purge.rs) |
| Crash or retry | Reconcile jobs from the manifest after restart. Identify work by table identity, field ID and generation. Retry unfinished work and discard obsolete completions, including completions for a deleted and recreated index. Record the last build error and retry count for operators. |

**Lance feasibility gate.** The upstream vector workspace pins Lance 10.0.0, which exposes `InvertedIndexParams` and `Scanner::full_text_search`. Prototype a filtered query that spans indexed rows, newly appended fragments, deletes and a replacement of the same key. Compare per-field scores against a complete scan of the same live corpus. Use native FTS when it passes. If its delta scoring or filter pushdown differs, the correctness fallback is a streaming two-pass scan of the pinned field: gather live corpus statistics, then score eligible rows and retain the best candidates. This is also the reference for incremental maintenance. Benchmark fallback cost before enabling large indexes. [Pinned Lance scanner](https://docs.rs/lance/10.0.0/lance/dataset/scanner/struct.Scanner.html)

### Batch indexing in the Lance plugin worker

Add a proposed `lance_text_index` job type to the existing Rust `weed-worker`. Its `JobHandler` advertises detection and execution through the admin plugin protocol alongside `lance_metadata_index` and `lance_vector_index`. Operators can run the worker on separate hosts and limit build concurrency independently of the query engines. `PutVectors` commits the row and its text projection. Tokenization for persistent postings, segment writes and segment merges run in the worker. The committed Lance fragments are the durable input, so a burst of small puts needs no per-request indexing job. [Worker protocol and deployment](https://github.com/seaweedfs/seaweedfs/blob/20854b3a6/seaweed-worker/README.md) · [Existing batched metadata-index handler](https://github.com/seaweedfs/seaweedfs/blob/20854b3a6/seaweed-worker/crates/lance/src/jobs/metadata_index.rs)

| When | Worker behavior |
| --- | --- |
| A field is enabled on existing data | Schedule the first backfill at the next detection pass regardless of size. Pin a starting manifest, process the live fragments in bounded batches and checkpoint coverage after each successful batch. Activate the field after the verified backfill. Writes arriving beyond the starting snapshot enter ordinary incremental maintenance. |
| Writes accumulate on an active field | On each detection pass, compare live fragments with the field generation’s committed coverage. Propose one job per table and field generation when uncovered rows **or** estimated text bytes reach a configured threshold, or when the oldest uncovered fragment reaches its age limit. The age trigger flushes a quiet index. The byte trigger catches a few large documents. |
| A worker executes or retries a batch | Reopen the manifest, skip fragments already covered or superseded, and select a bounded group of remaining fragments. Stream text within the worker memory budget. Publish a new immutable segment and its covered fragment IDs in the same conditional manifest commit. On conflict, reread coverage and retry the remaining work. Limit concurrent jobs per table. |

For an active field, a query arriving between batches searches the published postings and the uncovered live rows at the same snapshot, using consistent BM25 statistics as described above. A worker outage therefore increases query cost as the backlog grows. Expose uncovered rows and bytes, oldest pending age, indexing throughput and segment count so operators can see when capacity falls behind ingestion.

Size thresholds are tuning parameters. Benchmark short titles and long document bodies before choosing defaults. As an acceptance test, pause the worker, issue many small puts and repeated replacements, and query an active field immediately. Resume the worker and verify that the writes coalesce into batches, a below-threshold tail flushes on age, and killing a worker on either side of publication preserves both coverage and query results.

### When a physical merge pays for itself

**Ordinary indexing appends a segment and rewrites zero bytes of existing postings.** For a field with a 64 GiB index, publishing 64 MiB of new postings should write roughly 64 MiB of postings plus manifest metadata. Queries can search the existing segments together as soon as the manifest commits. Use Lance 10's explicit `OptimizeOptions::append()` scoped to the field's index name when all uncovered fragments fit the batch budget. For a larger backlog, build over an explicit bounded fragment set and publish only that coverage. Verify the older segment UUIDs and object sizes across repeated flushes. [Lance optimize options](https://docs.rs/lance-index/10.0.0/lance_index/optimize/struct.OptimizeOptions.html)

**Compaction is optional maintenance.** Start with automatic text-index compaction disabled. Measure how query fan-out affects latency at a fixed corpus size and how much space obsolete postings retain. Use those measurements to set the trigger for a separate, low-priority worker job. A field meeting its query and storage targets can keep its segments indefinitely. This matters for cold indexes, where merging can consume more I/O than future queries will save.

When compaction is enabled, choose a small group of similarly sized segments. Lance's `merge(n)` selects a tail of the index. For inverted indexes a multi-segment merge can reread and tokenize the source fragments, and with stable row IDs Lance can include older segments covering deleted rows. Inspect the full selection at the pinned version and budget **source bytes read, output bytes written and temporary disk space** before dispatch. Defer the merge if the selection includes a large base outside budget or its cost cannot be bounded. Keep serving the existing segments. Publish the replacement conditionally and retain old files while pinned readers still use them.

Verify cost as well as correctness. Run small appends against a large prebuilt field, then repeat with upserts and deletes scattered through old fragments. Record postings bytes written for fresh data and for rewrites separately, source bytes read, peak storage, segments touched per query and p95 latency. Compare ranking against the live-row oracle with compaction disabled and across a merge. This catches stale postings and segment-local BM25 statistics that could otherwise make correctness depend on a merge. Choose any automatic merge thresholds from this workload.

### Should each passage have its own needle?

Keep passage text in Lance for the first release. A SeaweedFS needle gives a blob an independently addressable file ID inside a packed volume. That is attractive for large passages fetched individually. The current engine can already rank keys first and fetch metadata for the selected rows in one Lance `take_rows` call. A keys-only query can skip that fetch entirely. Moving the text out of the row leaves the BM25 postings and their merge cost in place. [SeaweedFS blob layout](https://github.com/seaweedfs/seaweedfs/wiki/Blob-Store-Architecture) · [Vector engine](https://github.com/seaweedfs/seaweedfs/blob/20854b3a6/seaweed-vector/crates/server/src/service.rs)

The tradeoff depends on how many passages the caller reads. Fetching one cold passage by file ID can avoid reading a larger Lance text page. Judging 100 candidates in a SAG2 round can touch 100 distinct needles. Grouping reads by volume can reduce network trips, but scattered passages still require individual blob lookups and potentially random I/O. Index backfills and uncovered-row scans also need the text. Keeping a second full copy in a searchable projection would erode the storage benefit.

Evaluate an out-of-row representation only if passage reads or text rewrites dominate a measured workload. Compare inline Lance text, one needle per passage, and multiple passages in an immutable pack addressed by offset and length. Use the same corpus for cold and warm single-passage fetches, top-10 results, 100-candidate rounds, sustained ingest and full backfill. Record p95 latency, bytes read per returned passage, volume requests, index memory and total stored bytes.

For a needle-backed prototype, store an internal file ID per immutable passage revision and hydrate the original metadata through the authorized gateway. Write the body durably before committing its reference in Lance. A failed or ambiguous commit needs orphan reconciliation. Upserts allocate a fresh body and reclaim the old one only after all retained snapshots release it. Include the referenced bodies in backup, restore and bucket encryption handling.

### Compression of postings and passage text

Use Lance's native posting blocks for the first release. Lance 10 already bit-packs sorted document IDs and term frequencies. Queries can read the blocks they need. Wrapping an entire segment in a Zstd frame would make those selective reads more expensive. A trained dictionary also would not eliminate the tokenization and rewriting involved in a physical merge.

Treat a trained Zstd dictionary as a future experiment for **stored passage text**, especially short records that share vocabulary or boilerplate. The pinned Lance block codec supports Zstd and a compression level. Supplying a trained dictionary would require compatible writer and reader support. Compare native Lance text encoding, plain Zstd and dictionary Zstd on the same independently readable blocks, training on separate samples. Measure total bytes including the dictionary, indexing CPU and cold p95 passage-fetch latency. If adopted, record the immutable dictionary ID per new block or file, retain its dictionary for the lifetime of referencing snapshots, and apply rotation only to new writes. [Zstandard dictionary compression](https://facebook.github.io/zstd/)

## Query execution and pagination

1. Open the dataset once at version `V`. Resolve field generations, compile the existing metadata filter once and apply it before either branch truncates candidates. A field declared non-filterable may still be searched as text. Pass the vector branch through the current ANN and selective exact-search paths. Leave filter indexing and exact-search thresholds with their existing owners. [Filter benchmarks #12807](https://github.com/seaweedfs/seaweedfs/issues/12807) · [Scalar indexing #12808](https://github.com/seaweedfs/seaweedfs/issues/12808) · [Exact scoring #12809](https://github.com/seaweedfs/seaweedfs/issues/12809)
2. For each requested field, score matching rows with that field’s corpus statistics at `V`. Sum scores by live key before taking the best text candidates. A row can win on the strength of two second-place field scores. Taking only the top hits of each field can lose that row. Start with an exact streaming sum per row or a merge of row-ID-ordered posting streams. Any pruning optimization must prove an upper bound on the remaining sum. Keep per-field scores for returned matches.
3. For hybrid requests, start with a per-branch candidate window `B = min(10000, max(100, 4 × topK))`. Bound each global branch to `B` unique eligible keys. For single-modality requests, request `topK` directly. Break distance and BM25 ties by ascending UTF-8 key bytes, including at the candidate cutoff. Resolve a cutoff tie before truncation. Use a fixed field order when summing scores.
4. Assign one-based ranks. Each present branch contributes `1 / (60 + rank)` and an absent branch contributes zero. Sort the union by descending fused score and then ascending key bytes. Compute in double precision before serializing SDK floats. Return at most `topK` distinct keys. An empty text branch still permits vector hits in a hybrid query. An empty text-only search returns an empty list. The window, constant 60 and tie-break are proposed SeaweedFS defaults. AWS documents the fusion method but does not specify these parameters in its query guide.
5. For distributed execution, each worker uses the same version, filter, analyzer and **global per-field corpus statistics**. Merge disjoint worker candidates by distance and summed BM25 separately, assign global ranks, then fuse once. Shard-local IDF or shard-local RRF can change the winner. Initially route the whole hybrid query to one capable engine until distributed equivalence is demonstrated. A failed required branch fails the request.
6. Return at most 100 hits per page and an opaque authenticated `nextToken` bound to principal, index incarnation, request digest, version `V`, the engine's search parameters, offset and expiry. Keep no shared session state. Steps 1–4 fix the ranking at `V`, so any gateway and engine can serve the next page by re-running the query at `V` and skipping `offset` hits. An engine may cache the ranked keys and scores of a recent query in local memory, bounded in size and lifetime, so a client paging through one engine avoids recomputation. A cache miss recomputes the ranking. Test that a page served after a cache eviction, or by another engine, matches the cached page. Version `V` must outlive every token that names it. Today a table can set `seaweedfs.cleanup.retain_hours` to 0, and `purge` keeps only the latest version, so either could remove `V` while a client pages. Make the maximum token lifetime a retention floor for both jobs: neither removes a version younger than that, and a purge reclaims those versions on its next run. AWS keeps tokens valid for several minutes, so the floor delays a purge by minutes. Changed, expired or invalid tokens fail cleanly, including a token whose version is gone. A write between pages appears in a fresh query. Use a shared pagination path and explicitly test the transition for vector-only clients that currently receive more than 100 hits in one response. [AWS query pagination](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-vectors-query.html)

For a fusion unit test, give the text branch `[A, B]` and the vector branch `[B, C]`. At `topK=2`, B wins with `1/62 + 1/61`, followed by A with `1/61`. C has `1/62`. Add a separate aggregation test where title scores are A=5 and B=4, and body scores are C=5 and B=4. Text-only top-1 must return B with both score entries.

## Future extension: SAG2 multi-hop passage retrieval

SAG2 can use the text-only branch as a candidate retriever. Its reference implementation searches passages with SQLite FTS5, uses JEV to judge each candidate against the question and evidence already found, extracts terms from selected passages, and searches again. It deduplicates and diversifies the final evidence. A Lance-backed adapter could run this loop above the engine. The same published segments and uncovered rows serve every round. Index workers need no JEV calls or SAG2-specific compaction. [SAG2 paper](https://arxiv.org/abs/2610.22588) · [Reference algorithm and reproduction code](https://github.com/Zleap-AI/SAG-Benchmark/blob/main/sag2/README.md)

For a first prototype, ingest one passage per key, with searchable title and body plus retrievable document ID and source location. Use an opt-in retrieval service that calls a snapshot-pinned lexical search and fetches authorized passage text. Give every hop the same table version, principal and metadata predicate. The service owns JEV configuration, term expansion, deduplication and bounded hop, candidate, time and judge-call budgets. Its result contains passages and source locations. The public AWS `QueryVectors` operation retains its single-request BM25/RRF semantics.

Two implementation gaps matter. First, an S3 Vectors `PutVectors` record requires vector data even though SAG2 can query text alone. A prototype can use existing vector-bucket passages. An embedding-free deployment needs a text-ingest path, for example an ordinary Lance passage table exposed to the lexical retriever. Second, the reference expansion uses corpus term statistics, which the AWS response does not expose. Give the adapter an internal, snapshot-scoped way to obtain term statistics for authorized expansion terms. Compare zero-hop BM25 with two expansion rounds on a fixed multi-hop evidence set, recording evidence recall@10, latency and judge calls. Compare against the reference before claiming SAG2 parity.

## Implementation and release

Design baseline: upstream SeaweedFS `20854b3a6`. The gateway currently requires a nonempty vector, and the shared RPC represents result distance as a scalar. The worker already maintains derived columns for indexed metadata keys. Reuse its scheduling and recovery patterns for text indexes. Equality indexes and inverted text indexes need independent configuration and coverage. [Gateway](https://github.com/seaweedfs/seaweedfs/blob/20854b3a6/weed/s3api/s3vectors/handlers.go) · [RPC](https://github.com/seaweedfs/seaweedfs/blob/20854b3a6/weed/pb/vector.proto) · [Write path](https://github.com/seaweedfs/seaweedfs/blob/20854b3a6/seaweed-vector/crates/server/src/service.rs) · [Maintenance worker](https://github.com/seaweedfs/seaweedfs/blob/20854b3a6/seaweed-worker/crates/lance/src/jobs/metadata_index.rs)

| Deliverable | Verification before enabling |
| --- | --- |
| 1. SDK fixtures and Lance prototype | Pin a botocore model with `queryTexts` and `UpdateMetadataConfiguration`. Capture documented shapes and AWS observations separately. Cover all return flag combinations, empty results, single-branch hits, unavailable fields, analyzer boundaries and error codes. Run the fresh-fragment experiment above. This is the suggested first contributor task. |
| 2. Control plane and maintenance | Add handlers, request limits, IAM actions, describe-client plumbing and generation-aware worker jobs. Extend `weed shell` and the vector bucket admin view to configure fields and show analyzer, state, coverage, job progress and retryable errors. Exercise create replay, worker restarts, failed builds, concurrent updates and remove/re-add. |
| 3. Query path | Add a distinct text-capable query RPC with presence-aware scores/distances. Keep the original RPC for vector-only callers. Require explicit support for create-with-text and text updates too, as an older protobuf peer can ignore new fields. Fail closed on an incapable engine. Reject the SeaweedFS-specific `indexed-only` header on text requests until coverage of both branches has a defined contract. |
| 4. Cluster rollout | Upgrade gateways, engines and maintenance workers before enabling configuration. Fence older writers from text-enabled tables and prevent old gateways from accepting hybrid JSON as a vector-only query. On rollback, disable new configurations first and keep capable readers and writers for existing ones. Exercise these cases in a mixed-version cluster. The AWS query rules also change vector-only callers: before upgrading gateways, grant `s3vectors:GetVectors` to principals that filter or request metadata, move clients that ask for more than 100 hits to follow `nextToken`, and make clients that send `queryMode: CLASSIC` drop the field or send `ENHANCED`. Call out all three changes in the release notes. |

Extend `test/s3vectors/s3vectors_test.py` with SDK queries against the real gateway, engine and worker. Use distinct rare identifiers, common words, a semantic-only hit, ties, missing values, lists and a second tenant whose row would otherwise rank first. Check key order, field scores with tolerances, omitted fields, policy denial, page boundaries and an update between pages. Pause maintenance, acknowledge an upsert, then immediately query both old and new terms from another engine. Repeat for delete, engine restart, compaction and backfill racing a writer. Use a ranking oracle independent of the serving code.

Extend `test/s3vectors/perf_test.py` with seeded 50k and 1M-row corpora, short titles and long bodies, plus held-out queries with graded relevance judgments. Compare vector-only, text-only and hybrid on the same snapshots at `topK` 10, 100 and 1,000, with no filter and 10%, 1% and 0.01% selectivity. Measure recall@K against exhaustive retrieval and NDCG@K against the judgments. Report cold/warm p50, p95 and p99, throughput, peak memory, bytes read, index bytes per row, build time, ingest cost and latency while the worker catches up. Sweep candidate windows and record corpus, hardware, concurrency and cache state. Release requires deterministic fixture agreement, no stale or cross-tenant hits, and a measured choice of window and fallback limits. Publish quality and latency deltas against both baselines before choosing production defaults.
