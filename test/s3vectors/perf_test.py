"""Measure the S3 Vectors data plane end to end against the cluster fixture.

Opt-in through run_perf.sh or `make perf`; run_test.sh does not collect it.
Sizes come from the environment so the same module runs a quick smoke pass or
a larger profile:

    PERF_VECTORS      vectors to ingest (10000)
    PERF_DIM          dimension (128)
    PERF_BATCH        vectors per PutVectors call, at most 500 (500)
    PERF_QUERIES      timed queries per scenario (100)
    PERF_TOPK         topK (10)
    PERF_CONCURRENCY  client threads for the throughput scenario ("1,4,8")
    PERF_RECALL       queries checked against an exact search (20)
    PERF_REPORT       JSON report path (perf-results.json in the cluster dir)
    PERF_INDEX        1 builds the vector index after ingest with weed-vector-cli,
                      on the hybrid table too, so the queries run through it
                      (PERF_PARTITIONS overrides the partition count)
    PERF_CLUSTERS     draw vectors around this many shared centres instead of
                      independently (0); PERF_NOISE is the spread around a
                      centre (0.3). Independent Gaussian vectors have no
                      locality for an IVF index to use, so recall through one
                      only tracks the fraction of partitions probed.

The filter workload (test_query_filter_workload) writes the same vectors to
one more index per locality, each row with an `author` key, and queries
`{"author": name}` for each planted author plus an unfiltered control:

    PERF_FILTER_AUTHORS   planted authors, name=share of the rows or name=#rows
                          ("alice=0.1,bob=0.01,carol=0.0001,dave=#5,nobody=#0":
                          10%, 1%, 0.01% (at least one row), fewer than topK,
                          no match); every other row gets one of u0..u999
    PERF_FILTER_LOCALITY  "scattered": each author's rows are drawn at random
                          (seed 5) over the whole index; "clustered": they are
                          consecutive keys, written together, so they land in
                          few fragments ("scattered"; both: "scattered,clustered")
    PERF_FILTER_ROUNDS    rounds; each round runs every author and locality in
                          turn (1)

Each scenario times PERF_QUERIES queries after one untimed call and reports
the eligible rows, p50/p95, recall@k of every query against an exact cosine
search over the eligible rows (numpy, the same tie rule as `recall`), the
results per query (including fewer than topK), hits without a finite
distance, responses without a `vectors` field (counted, and the test fails
after every scenario ran; results and recall then come from the same query
repeated, untimed, without returnDistance), and the reads per query: the engine's cache_requests_total misses,
storage_read_seconds count and storage_read_bytes_total (immutable files
only) and the volume server's request_total (every request,
manifests included). The engine does not expose the partitions a query
probed.

The hybrid workload (test_hybrid_workload) writes passages to one more index
with text-search fields `title` and `body` and compares vector-only, text-only
and hybrid queries on them:

    PERF_TEXT_ROWS     passages (3000); each belongs to one of PERF_TEXT_TOPICS
                       topics (20), its vector drawn around the topic's centre
                       (PERF_NOISE), its title and body from the topic's words,
                       shared common words and, in some passages, one of the
                       topic's rare codes
    PERF_TEXT_QUERIES  queries per scenario (20); each targets a topic and one
                       of its codes. A passage holding the code is graded 2,
                       another passage of the topic 1, every other passage 0
    PERF_TEXT_TOPK     topK values ("10,100,1000")
    PERF_TEXT_TENANTS  planted tenants filtered on, as PERF_FILTER_AUTHORS
                       ("t10=0.1,t1=0.01,t001=0.0001"); every scenario also
                       runs unfiltered

Each scenario reports NDCG@k against the grades, recall@k of vector-only
queries against an exact search over the eligible passages, and latencies of
whole queries, every page included. With VECTOR_WORKER=1 the text queries run
once while no index segment covers the passages, then the lance_text_index job
publishes segments and every scenario runs over them; without the worker
every scenario runs on unindexed passages. Hybrid queries take each ranking's
candidates from a window of clamp(4 x topK, 100, 10000), which the engine
fixes.

Each timed scenario starts with one untimed call. Timings only report; the
assertions check correctness (recall against an exact client-side search,
complete listings), never speed. Recall through an index is approximate, so
PERF_INDEX runs report it without asserting it.
"""

import concurrent.futures
import json
import math
import os
from pathlib import Path
import platform
import random
import re
import statistics
import subprocess
import time
import urllib.request
import uuid

import boto3
from botocore.config import Config
import numpy as np
import pytest

HERE = Path(__file__).resolve().parent
VECTORS = int(os.environ.get("PERF_VECTORS", "10000"))
DIM = int(os.environ.get("PERF_DIM", "128"))
BATCH = int(os.environ.get("PERF_BATCH", "500"))
QUERIES = int(os.environ.get("PERF_QUERIES", "100"))
TOPK = int(os.environ.get("PERF_TOPK", "10"))
CONCURRENCY = [int(c) for c in os.environ.get("PERF_CONCURRENCY", "1,4,8").split(",")]
CATEGORIES = 10
RECALL_SAMPLE = int(os.environ.get("PERF_RECALL", "20"))
INDEXED = bool(os.environ.get("PERF_INDEX"))
CLUSTERS = int(os.environ.get("PERF_CLUSTERS", "0"))
NOISE = float(os.environ.get("PERF_NOISE", "0.3"))
INDEX = "perf"
FILTER_AUTHORS = os.environ.get("PERF_FILTER_AUTHORS", "alice=0.1,bob=0.01,carol=0.0001,dave=#5,nobody=#0")
FILTER_LOCALITY = os.environ.get("PERF_FILTER_LOCALITY", "scattered").split(",")
FILTER_ROUNDS = int(os.environ.get("PERF_FILTER_ROUNDS", "1"))
FILTER_SEED = 5
TEXT_ROWS = int(os.environ.get("PERF_TEXT_ROWS", "3000"))
TEXT_TOPICS = int(os.environ.get("PERF_TEXT_TOPICS", "20"))
TEXT_QUERIES = int(os.environ.get("PERF_TEXT_QUERIES", "20"))
TEXT_TOPK = [int(k) for k in os.environ.get("PERF_TEXT_TOPK", "10,100,1000").split(",")]
TEXT_TENANTS = os.environ.get("PERF_TEXT_TENANTS", "t10=0.1,t1=0.01,t001=0.0001")
COMMON_WORDS = ("the and for with from this that unit system device power mode setting value check "
                "reset level status panel cable switch sensor manual guide step note").split()

REPORT = {}


def summarize(seconds):
    ms = sorted(s * 1000 for s in seconds)

    def pct(p):
        return ms[min(len(ms) - 1, max(0, math.ceil(p * len(ms)) - 1))]

    return {"n": len(ms), "mean_ms": statistics.fmean(ms), "p50_ms": pct(0.50),
            "p95_ms": pct(0.95), "p99_ms": pct(0.99), "max_ms": ms[-1]}


def around(rng, centre):
    return [round(c + NOISE * rng.gauss(0, 1), 5) for c in centre]


def timed(call):
    start = time.perf_counter()
    result = call()
    return time.perf_counter() - start, result


def client(endpoint):
    return boto3.client("s3vectors", endpoint_url=endpoint, aws_access_key_id="test",
                        aws_secret_access_key="test", region_name="us-east-1",
                        config=Config(connect_timeout=3, read_timeout=300, retries={"max_attempts": 0},
                                      max_pool_connections=max(CONCURRENCY) + 2))


def recall(data, query, k, hits, keep=None):
    """Hits in the exact cosine top-k over the ingested vectors. Hits within
    1e-6 of the k-th best score fill the slots the top-k leaves for that tie:
    tied vectors are interchangeable, and the server ranks in float32."""
    qn = math.sqrt(sum(x * x for x in query))

    def score(i):
        vector, norm = data[i]
        return sum(a * b for a, b in zip(vector, query)) / (norm * qn)

    def eligible(i):
        return keep is None or keep(i)

    best = sorted((score(i) for i in range(len(data)) if eligible(i)), reverse=True)[:k]
    found = {int(h["key"][1:]) for h in hits}
    cutoff = best[-1]
    scores = [score(i) for i in found if eligible(i)]
    above = sum(1 for s in scores if s > cutoff + 1e-6)
    tied = sum(1 for s in scores if abs(s - cutoff) <= 1e-6)
    slots = len(best) - sum(1 for s in best if s > cutoff + 1e-6)
    return (above + min(tied, slots)) / len(best)


def list_all(s3v, args, **extra):
    keys, token = [], None
    while True:
        page = s3v.list_vectors(**args, maxResults=500, **extra, **({"nextToken": token} if token else {}))
        keys.extend(vector["key"] for vector in page["vectors"])
        token = page.get("nextToken")
        if not token:
            return keys


def assert_complete(keys):
    assert len(keys) == VECTORS and set(keys) == {f"v{i}" for i in range(VECTORS)}


@pytest.fixture(scope="module")
def perf(cluster):
    assert 1 <= BATCH <= 500 and VECTORS >= BATCH
    rng = random.Random(1)
    centres = [[rng.gauss(0, 1) for _ in range(DIM)] for _ in range(CLUSTERS)]

    def vector():
        if not centres:
            return [round(rng.gauss(0, 1), 5) for _ in range(DIM)]
        return around(rng, rng.choice(centres))

    data = []
    for _ in range(VECTORS):
        v = vector()
        data.append((v, math.sqrt(sum(x * x for x in v))))
    queries = [vector() for _ in range(QUERIES)]

    s3v = client(cluster["endpoint"])
    bucket = "perf-" + uuid.uuid4().hex[:12]
    s3v.create_vector_bucket(vectorBucketName=bucket)
    s3v.create_index(vectorBucketName=bucket, indexName=INDEX, dataType="float32",
                     dimension=DIM, distanceMetric="cosine")
    args = {"vectorBucketName": bucket, "indexName": INDEX}
    combo = re.sub(r"^vectors-|\d+$", "", cluster["directory"].name)
    REPORT[combo] = {"config": {"vectors": VECTORS, "dim": DIM, "batch": BATCH, "queries": QUERIES,
                                "clusters": CLUSTERS, "noise": NOISE,
                                "top_k": TOPK, "concurrency": CONCURRENCY, "cpus": os.cpu_count(),
                                "load_1m": os.getloadavg()[0], "machine": platform.machine()}}
    yield {"client": s3v, "endpoint": cluster["endpoint"], "args": args, "data": data,
           "queries": queries, "report": REPORT[combo], "cluster": cluster, "bucket": bucket}
    s3v.delete_index(**args)
    s3v.delete_vector_bucket(vectorBucketName=bucket)
    path = Path(os.environ.get("PERF_REPORT", cluster["directory"] / "perf-results.json"))
    path.write_text(json.dumps(REPORT, indent=2))
    print_report(combo, REPORT[combo], path)


def test_ingest(perf):
    s3v, args, data = perf["client"], perf["args"], perf["data"]
    latencies = []
    start = time.perf_counter()
    for offset in range(0, VECTORS, BATCH):
        batch = [{"key": f"v{i}", "data": {"float32": data[i][0]},
                  "metadata": {"category": f"c{i % CATEGORIES}", "n": i}}
                 for i in range(offset, min(offset + BATCH, VECTORS))]
        seconds, _ = timed(lambda: s3v.put_vectors(**args, vectors=batch))
        latencies.append(seconds)
    total = time.perf_counter() - start
    tenth = max(1, len(latencies) // 10)
    perf["report"]["ingest"] = {
        "vectors_per_s": VECTORS / total, "seconds": total, "calls": summarize(latencies),
        "first_tenth_mean_ms": statistics.fmean(latencies[:tenth]) * 1000,
        "last_tenth_mean_ms": statistics.fmean(latencies[-tenth:]) * 1000,
    }


def test_upsert_existing(perf):
    s3v, args, data = perf["client"], perf["args"], perf["data"]
    keys = random.Random(2).sample(range(VECTORS), BATCH)
    batch = [{"key": f"v{i}", "data": {"float32": data[i][0]},
              "metadata": {"category": f"c{i % CATEGORIES}", "n": i}} for i in keys]
    latencies = [timed(lambda: s3v.put_vectors(**args, vectors=batch))[0] for _ in range(5)]
    perf["report"]["upsert_existing"] = summarize(latencies)
    assert_complete(list_all(s3v, args))


def build_index(perf, index):
    cli = Path(os.environ.get("VECTOR_CLI_BINARY", HERE / "weed-vector-cli")).resolve()
    assert cli.is_file(), f"missing {cli}; run make ./weed-vector-cli"
    command = [str(cli), "--masters", perf["cluster"]["masters"],
               "--filer-signing-key", perf["cluster"]["filer_signing_key"],
               "--filer-group", os.environ.get("VECTOR_FILER_GROUP", ""),
               "index", "build", f"{perf['bucket']}$vector${index}"]
    if os.environ.get("PERF_PARTITIONS"):
        command += ["--partitions", os.environ["PERF_PARTITIONS"]]
    seconds, out = timed(lambda: subprocess.run(command, check=True, capture_output=True, text=True,
                                                cwd=perf["cluster"]["directory"], env=perf["cluster"]["env"]))
    report = json.loads(out.stdout)
    coverage = report["coverage"]
    assert len(coverage) == 1 and coverage[0]["unindexed_rows"] == 0, coverage
    return {"seconds": seconds, "segments": coverage[0]["segments"],
            "partitions": int(os.environ.get("PERF_PARTITIONS", "0")) or None}


def test_build_index(perf):
    if not INDEXED:
        pytest.skip("PERF_INDEX not set")
    perf["report"]["index"] = build_index(perf, INDEX)


def run_queries(perf, name, **extra):
    s3v, args, data, queries = perf["client"], perf["args"], perf["data"], perf["queries"]
    latencies, recalls = [], []
    keep = None
    if "filter" in extra:
        keep = lambda i: i % CATEGORIES == 3  # noqa: E731
    s3v.query_vectors(**args, queryVector={"float32": queries[0]}, topK=TOPK, **extra)
    for n, query in enumerate(queries):
        seconds, response = timed(lambda: s3v.query_vectors(
            **args, queryVector={"float32": query}, topK=TOPK, returnDistance=True, **extra))
        latencies.append(seconds)
        if keep:
            assert all(keep(int(h["key"][1:])) for h in response["vectors"]), response["vectors"]
        if n < RECALL_SAMPLE:
            recalls.append(recall(data, query, TOPK, response["vectors"], keep))
    perf["report"][name] = {**summarize(latencies), "recall_at_k": statistics.fmean(recalls) if recalls else None}
    assert INDEXED or not recalls or statistics.fmean(recalls) >= 0.9


def test_query(perf):
    run_queries(perf, "query")


def test_query_with_metadata(perf):
    run_queries(perf, "query_return_metadata", returnMetadata=True)


def test_query_filtered(perf):
    run_queries(perf, "query_filtered_10pct", filter={"category": {"$eq": "c3"}})


def plant_authors(locality, rows=VECTORS, specs=FILTER_AUTHORS):
    """Each row's author: the planted authors take their share of the rows,
    at random positions or as consecutive keys, and every other row one of
    u0..u999."""
    rng = random.Random(FILTER_SEED)
    authors = [f"u{rng.randrange(1000)}" for _ in range(rows)]
    order = list(range(rows))
    if locality == "scattered":
        rng.shuffle(order)
    else:
        assert locality == "clustered", locality
    planted, cut = {}, 0
    for spec in specs.split(","):
        name, size = spec.split("=")
        count = int(size[1:]) if size.startswith("#") else max(1, round(rows * float(size)))
        assert not name.startswith("u") and cut + count <= rows, spec
        for i in order[cut:cut + count]:
            authors[i] = name
        planted[name] = count
        cut += count
    return authors, planted


def engine_reads(cluster):
    """Counters of the reads a query makes: the engine's read cache misses,
    storage fetches and bytes, and the volume server's requests."""
    names = {'SeaweedFS_vector_cache_requests_total{result="miss"}': "cache_misses",
             "SeaweedFS_vector_storage_read_seconds_count": "storage_reads",
             "SeaweedFS_vector_storage_read_bytes_total": "storage_bytes"}
    values = dict.fromkeys([*names.values(), "volume_requests"], 0.0)
    with urllib.request.urlopen(cluster["vector_metrics"] + "/metrics", timeout=5) as response:
        for line in response.read().decode().splitlines():
            name, _, value = line.rpartition(" ")
            if name in names:
                values[names[name]] = float(value)
    with urllib.request.urlopen(cluster["volume_metrics"] + "/metrics", timeout=5) as response:
        for line in response.read().decode().splitlines():
            if line.startswith("SeaweedFS_volumeServer_request_total{"):
                values["volume_requests"] += float(line.rpartition(" ")[2])
    return values


def filtered_recall(unit, eligible, query, k, hits):
    """`recall` over the eligible rows with numpy; None when no row is eligible."""
    if not len(eligible):
        return None
    q = np.asarray(query, dtype=np.float64)
    q /= np.linalg.norm(q)
    scores = unit[eligible] @ q
    best = -np.sort(-scores)[:k]
    cutoff = best[-1]
    keys = [int(h["key"][1:]) for h in hits]
    assert len(set(keys)) == len(keys), hits
    found = unit[keys] @ q if hits else np.empty(0)
    above = int(np.sum(found > cutoff + 1e-6))
    tied = int(np.sum(np.abs(found - cutoff) <= 1e-6))
    slots = len(best) - int(np.sum(best > cutoff + 1e-6))
    return (above + min(tied, slots)) / len(best)


def test_query_filter_workload(perf):
    s3v, data, queries, cluster = perf["client"], perf["data"], perf["queries"], perf["cluster"]
    if cluster["mode"] != "single":
        pytest.skip("restart_engine restarts one engine")
    unit = np.array([v for v, _ in data], dtype=np.float64)
    unit /= np.linalg.norm(unit, axis=1, keepdims=True)
    indexes, eligible, setup = {}, {}, {}
    empty = []
    try:
        for locality in FILTER_LOCALITY:
            authors, planted = plant_authors(locality)
            index = f"filter-{locality}"
            s3v.create_index(vectorBucketName=perf["bucket"], indexName=index, dataType="float32",
                             dimension=DIM, distanceMetric="cosine")
            args = {"vectorBucketName": perf["bucket"], "indexName": index}
            indexes[locality] = args
            start = time.perf_counter()
            for offset in range(0, VECTORS, BATCH):
                s3v.put_vectors(**args, vectors=[
                    {"key": f"v{i}", "data": {"float32": data[i][0]},
                     "metadata": {"category": f"c{i % CATEGORIES}", "n": i, "author": authors[i]}}
                    for i in range(offset, min(offset + BATCH, VECTORS))])
            setup[locality] = {"ingest_seconds": time.perf_counter() - start,
                               "index": build_index(perf, index) if INDEXED else None}
            for name in planted:
                eligible[locality, name] = np.array([i for i, a in enumerate(authors) if a == name], dtype=np.int64)
            assert {name: len(eligible[locality, name]) for name in planted} == planted
        eligible.update({(locality, None): np.arange(VECTORS) for locality in FILTER_LOCALITY})
        perf["report"]["filter_workload"] = report = {
            "seed": FILTER_SEED, "authors": FILTER_AUTHORS, "eligible": planted,
            "rounds": FILTER_ROUNDS, "setup": setup, "partitions_probed": "not exposed by the engine", "runs": []}
        cluster["restart_engine"]()
        for round_ in range(FILTER_ROUNDS):
            for author in [None, *planted]:
                for locality in FILTER_LOCALITY:
                    args = indexes[locality]
                    rows = eligible[locality, author]
                    keep = set(rows.tolist())
                    extra = {"filter": {"author": author}} if author else {}
                    s3v.query_vectors(**args, queryVector={"float32": queries[0]}, topK=TOPK, **extra)
                    latencies, recalls, results, nonfinite, without_vectors = [], [], [], 0, 0
                    reads = dict.fromkeys(engine_reads(cluster), 0.0)
                    for query in queries:
                        before = engine_reads(cluster)
                        seconds, response = timed(lambda: s3v.query_vectors(
                            **args, queryVector={"float32": query}, topK=TOPK, returnDistance=True, **extra))
                        after = engine_reads(cluster)
                        for name in reads:
                            reads[name] += after[name] - before[name]
                        latencies.append(seconds)
                        if "vectors" in response:
                            nonfinite += sum(1 for h in response["vectors"]
                                             if not math.isfinite(h.get("distance", math.nan)))
                        else:
                            without_vectors += 1
                            response = s3v.query_vectors(**args, queryVector={"float32": query}, topK=TOPK, **extra)
                        hits = response["vectors"]
                        assert all(int(h["key"][1:]) in keep for h in hits), hits
                        assert len(hits) <= min(TOPK, len(rows)), hits
                        results.append(len(hits))
                        recalls.append(filtered_recall(unit, rows, query, TOPK, hits))
                    recalls = [r for r in recalls if r is not None]
                    row = {"round": round_, "locality": locality, "author": author,
                           "eligible": len(rows), **summarize(latencies),
                           "recall_at_k": statistics.fmean(recalls) if recalls else None,
                           "min_recall_at_k": min(recalls) if recalls else None,
                           "results_mean": statistics.fmean(results), "results_min": min(results),
                           "nonfinite_distances": nonfinite, "responses_without_vectors": without_vectors,
                           **{f"{name}_per_query": value / len(queries) for name, value in reads.items()},
                           "load_1m": os.getloadavg()[0]}
                    report["runs"].append(row)
                    print(json.dumps(row))
                    assert INDEXED or not recalls or statistics.fmean(recalls) >= 0.9
                    if without_vectors:
                        empty.append(f"{locality} {author}: {without_vectors}")
    finally:
        cluster["restart_engine"]()
        for args in indexes.values():
            s3v.delete_index(**args)
    assert not empty, f"responses without a vectors field: {empty}"


def passages():
    """The hybrid corpus: passages, their topics and codes, and the queries
    with their grades. Topic t has words t{t}w0..t{t}w9 and codes e{t}c0..e{t}c2;
    about one passage in 25 holds one of its topic's codes."""
    rng = random.Random(7)
    centres = [[rng.gauss(0, 1) for _ in range(DIM)] for _ in range(TEXT_TOPICS)]
    words = [[f"t{t}w{j}" for j in range(10)] for t in range(TEXT_TOPICS)]
    rows = []
    for _ in range(TEXT_ROWS):
        topic = rng.randrange(TEXT_TOPICS)
        code = f"e{topic}c{rng.randrange(3)}" if rng.random() < 0.04 else None
        title = " ".join(rng.sample(words[topic], 2) + rng.sample(COMMON_WORDS, 2))
        body = [rng.choice(words[topic]) if rng.random() < 0.35 else rng.choice(COMMON_WORDS)
                for _ in range(rng.randint(40, 120))]
        if code:
            body.insert(rng.randrange(len(body) + 1), code)
        rows.append({"topic": topic, "code": code, "title": title, "body": " ".join(body),
                     "vector": around(rng, centres[topic])})
    codes = sorted({r["code"] for r in rows if r["code"]})
    queries = []
    for n in range(TEXT_QUERIES):
        code = codes[n * len(codes) // TEXT_QUERIES]
        topic = int(code[1:code.index("c")])
        queries.append({"vector": around(rng, centres[topic]), "code": code, "topic": topic,
                        "title": " ".join(rng.sample(words[topic], 2))})
    return rows, queries


def grade(row, query):
    return 2 if row["code"] == query["code"] else 1 if row["topic"] == query["topic"] else 0


def ndcg(rows, eligible, query, k, hits):
    gains = sorted((grade(rows[i], query) for i in eligible), reverse=True)[:k]
    ideal = sum((2 ** g - 1) / math.log2(n + 2) for n, g in enumerate(gains))
    got = sum((2 ** grade(rows[int(h["key"][1:])], query) - 1) / math.log2(n + 2)
              for n, h in enumerate(hits))
    return got / ideal if ideal else None


def query_pages(s3v, args, **request):
    """Every page of one query: its hits and the latency of all its pages."""
    hits, token, start = [], None, time.perf_counter()
    while True:
        page = s3v.query_vectors(**args, **request, **({"nextToken": token} if token else {}))
        hits.extend(page["vectors"])
        token = page.get("nextToken")
        if not token:
            return time.perf_counter() - start, hits


def query_latencies(s3v, args, queries, mode, k):
    """One latency per complete query, every page of it included."""
    return [query_pages(s3v, args, **hybrid_request(q, mode, k, None))[0] for q in queries]


def hybrid_request(query, mode, k, tenant):
    request = {"topK": k, "returnDistance": True}
    if mode != "text":
        request["queryVector"] = {"float32": query["vector"]}
    if mode != "vector":
        request["queryTexts"] = [{"metadataKey": "title", "text": query["title"]},
                                 {"metadataKey": "body", "text": query["code"]}]
    if tenant:
        request["filter"] = {"tenant": tenant}
    return request


def hybrid_scenario(s3v, args, rows, unit, queries, mode, k, tenant, tenants):
    eligible = [i for i in range(len(rows)) if tenant is None or tenants[i] == tenant]
    keep = set(eligible)
    latencies, ndcgs, recalls = [], [], []
    query_pages(s3v, args, **hybrid_request(queries[0], mode, k, tenant))
    for query in queries:
        seconds, hits = query_pages(s3v, args, **hybrid_request(query, mode, k, tenant))
        keys = [int(h["key"][1:]) for h in hits]
        assert len(set(keys)) == len(keys) and set(keys) <= keep and len(keys) <= k, hits
        latencies.append(seconds)
        score = ndcg(rows, eligible, query, k, hits)
        if score is not None:
            ndcgs.append(score)
        if mode == "vector":
            recalls.append(filtered_recall(unit, np.array(eligible, dtype=np.int64), query["vector"], k, hits))
    recalls = [r for r in recalls if r is not None]
    return {"mode": mode, "top_k": k, "tenant": tenant, "eligible": len(eligible), **summarize(latencies),
            "ndcg_at_k": statistics.fmean(ndcgs) if ndcgs else None,
            "recall_at_k": statistics.fmean(recalls) if recalls else None}


def run_text_job(cluster):
    """Has the lance_text_index job build segments over every uncovered row of
    both text-search fields, one job each, and checks that none is left."""
    def call(path, method="GET", body=None):
        data = json.dumps(body).encode() if body is not None else None
        request = urllib.request.Request(f"{cluster['admin']}/api/plugin/job-types/lance_text_index{path}",
                                         data=data, method=method,
                                         headers={"Content-Type": "application/json"} if data else {})
        with urllib.request.urlopen(request, timeout=1800) as response:
            return json.load(response)

    call("/config", "PUT", {"admin_runtime": {"enabled": False},
                            "worker_config_values": {"min_unindexed_rows": {"int64_value": "1"}}})
    seconds, run = timed(lambda: call("/run", "POST", {"timeout_seconds": 1790}))
    assert run["success_count"] == 2 and run["error_count"] == 0, run
    again = call("/run", "POST", {"timeout_seconds": 60})
    assert again["detected_count"] == 0, again
    return {"seconds": seconds, "jobs": run["success_count"]}


def test_hybrid_workload(perf):
    s3v, cluster = perf["client"], perf["cluster"]
    rows, queries = passages()
    unit = np.array([r["vector"] for r in rows], dtype=np.float64)
    unit /= np.linalg.norm(unit, axis=1, keepdims=True)
    tenants, planted = plant_authors("scattered", TEXT_ROWS, TEXT_TENANTS)
    args = {"vectorBucketName": perf["bucket"], "indexName": "hybrid"}
    s3v.create_index(**args, dataType="float32", dimension=DIM, distanceMetric="cosine",
                     metadataConfiguration={"textSearchConfigurations": [{"metadataKey": "title"},
                                                                          {"metadataKey": "body"}]})
    try:
        start = time.perf_counter()
        for offset in range(0, TEXT_ROWS, BATCH):
            s3v.put_vectors(**args, vectors=[
                {"key": f"h{i}", "data": {"float32": rows[i]["vector"]},
                 "metadata": {"title": rows[i]["title"], "body": rows[i]["body"], "tenant": tenants[i]}}
                for i in range(offset, min(offset + BATCH, TEXT_ROWS))])
        report = perf["report"]["hybrid"] = {
            "rows": TEXT_ROWS, "topics": TEXT_TOPICS, "queries": TEXT_QUERIES, "tenants": planted,
            "window": "clamp(4 x topK, 100, 10000), fixed by the engine",
            "ingest_seconds": time.perf_counter() - start, "runs": [],
            "vector_index": build_index(perf, args["indexName"]) if INDEXED else None}
        vectors = "indexed" if INDEXED else "flat"

        def scenarios(state, modes, ks, filters):
            for k in ks:
                for tenant in filters:
                    for mode in modes:
                        run = hybrid_scenario(s3v, args, rows, unit, queries, mode, k, tenant, tenants)
                        row = {"state": state, "vectors": vectors, **run}
                        report["runs"].append(row)
                        print(json.dumps(row))

        tenant_names = [None, *planted]
        if cluster.get("admin"):
            scenarios("unindexed", ("text", "hybrid"), TEXT_TOPK[:1], [None])
            report["text_index_job"] = run_text_job(cluster)
            state = "indexed"
        else:
            state = "unindexed"
        scenarios(state, ("vector", "text", "hybrid"), TEXT_TOPK, tenant_names)
        throughput = {}
        for threads in CONCURRENCY:
            clients = [client(perf["endpoint"]) for _ in range(threads)]
            for c in clients:
                query_latencies(c, args, queries[:1], "hybrid", TEXT_TOPK[0])

            def run(worker):
                return query_latencies(clients[worker], args, (queries * threads)[worker::threads], "hybrid",
                                       TEXT_TOPK[0])

            begin = time.perf_counter()
            with concurrent.futures.ThreadPoolExecutor(threads) as pool:
                latencies = [s for chunk in pool.map(run, range(threads)) for s in chunk]
            throughput[str(threads)] = {"qps": len(latencies) / (time.perf_counter() - begin),
                                        **summarize(latencies)}
        report["hybrid_throughput"] = throughput
    finally:
        s3v.delete_index(**args)


def test_query_latencies_count_every_page_once():
    class TwoPages:
        def __init__(self):
            self.tokens = []

        def query_vectors(self, **request):
            self.tokens.append(request.get("nextToken"))
            if "nextToken" in request:
                return {"vectors": [{"key": "h1"}]}
            return {"vectors": [{"key": "h0"}], "nextToken": "t"}

    pages = TwoPages()
    query = {"vector": [1.0], "title": "t", "code": "c"}
    assert len(query_latencies(pages, {}, [query], "hybrid", 150)) == 1
    assert pages.tokens == [None, "t"]


def test_query_throughput(perf):
    args, queries = perf["args"], perf["queries"]
    results = {}
    for threads in CONCURRENCY:
        clients = [client(perf["endpoint"]) for _ in range(threads)]
        for s3v in clients:
            s3v.query_vectors(**args, queryVector={"float32": queries[0]}, topK=TOPK)
        work = queries * threads

        def run(worker):
            s3v = clients[worker]
            return [timed(lambda: s3v.query_vectors(**args, queryVector={"float32": query}, topK=TOPK))[0]
                    for query in work[worker::threads]]

        start = time.perf_counter()
        with concurrent.futures.ThreadPoolExecutor(threads) as pool:
            latencies = [s for chunk in pool.map(run, range(threads)) for s in chunk]
        elapsed = time.perf_counter() - start
        results[str(threads)] = {"qps": len(work) / elapsed, **summarize(latencies)}
    perf["report"]["query_throughput"] = results


def test_get_vectors(perf):
    s3v, args = perf["client"], perf["args"]
    rng = random.Random(3)
    size = min(100, VECTORS)
    s3v.get_vectors(**args, keys=["v0"])
    latencies = []
    for _ in range(max(1, QUERIES // 2)):
        keys = [f"v{i}" for i in rng.sample(range(VECTORS), size)]
        seconds, response = timed(lambda: s3v.get_vectors(
            **args, keys=keys, returnData=True, returnMetadata=True))
        latencies.append(seconds)
        assert len(response["vectors"]) == size
    perf["report"]["get_vectors"] = {**summarize(latencies), "keys": size}


def test_list_vectors(perf):
    args = perf["args"]
    results = {}
    for segments in (1, 4, 16):
        clients = [client(perf["endpoint"]) for _ in range(segments)]
        for s3v in clients:
            s3v.list_vectors(**args, maxResults=1)

        def scan(segment):
            extra = {"segmentCount": segments, "segmentIndex": segment} if segments > 1 else {}
            return list_all(clients[segment], args, **extra)

        start = time.perf_counter()
        with concurrent.futures.ThreadPoolExecutor(segments) as pool:
            listed = [key for keys in pool.map(scan, range(segments)) for key in keys]
        elapsed = time.perf_counter() - start
        assert_complete(listed)
        results[str(segments)] = {"seconds": elapsed, "vectors_per_s": VECTORS / elapsed}
    perf["report"]["list_vectors_segments"] = results


def test_delete_vectors(perf):
    s3v, args = perf["client"], perf["args"]
    size = min(100, VECTORS)
    keys = [f"v{i}" for i in random.Random(4).sample(range(VECTORS), size * min(5, VECTORS // size))]
    latencies = [timed(lambda: s3v.delete_vectors(**args, keys=keys[n:n + size]))[0]
                 for n in range(0, len(keys), size)]
    perf["report"]["delete_vectors"] = {**summarize(latencies), "keys": size}


def print_report(combo, report, path):
    cfg = report["config"]
    lines = [f"\n== S3 Vectors perf [{combo}]: {cfg['vectors']} x {cfg['dim']}d cosine, "
             f"topK {cfg['top_k']}, {cfg['cpus']} CPUs, load {cfg['load_1m']:.1f}"]
    index = report.get("index")
    if index:
        lines.append(f"index built in {index['seconds']:.1f} s, {index['segments']} segment(s)")
    ingest = report.get("ingest")
    if ingest:
        lines.append(f"ingest            {ingest['vectors_per_s']:9.0f} vectors/s  "
                     f"batch p50 {ingest['calls']['p50_ms']:.0f} ms, first tenth "
                     f"{ingest['first_tenth_mean_ms']:.0f} ms -> last tenth {ingest['last_tenth_mean_ms']:.0f} ms")
    for name in ("upsert_existing", "query", "query_return_metadata", "query_filtered_10pct",
                 "get_vectors", "delete_vectors"):
        if name in report:
            r = report[name]
            label = f"{name} ({r['keys']} keys)" if "keys" in r else name
            extra = f"  recall@k {r['recall_at_k']:.3f}" if r.get("recall_at_k") is not None else ""
            lines.append(f"{label:<26} p50 {r['p50_ms']:7.1f} ms  p95 {r['p95_ms']:7.1f} ms  "
                         f"p99 {r['p99_ms']:7.1f} ms{extra}")
    for threads, r in report.get("query_throughput", {}).items():
        lines.append(f"query x{threads:<3} threads    {r['qps']:7.1f} qps   p50 {r['p50_ms']:7.1f} ms  "
                     f"p95 {r['p95_ms']:7.1f} ms")
    for r in report.get("filter_workload", {}).get("runs", []):
        recall_text = "n/a" if r["recall_at_k"] is None else f"{r['recall_at_k']:.3f}"
        lines.append(f"filter r{r['round']} {r['locality']:<9} {str(r['author']):<8} "
                     f"{r['eligible']:>7} rows  p50 {r['p50_ms']:7.1f} ms  p95 {r['p95_ms']:7.1f} ms  "
                     f"recall@k {recall_text}  results {r['results_mean']:.1f} (min {r['results_min']})  "
                     f"empty {r['responses_without_vectors']}  "
                     f"volume requests {r['volume_requests_per_query']:.0f}")
    hybrid = report.get("hybrid")
    if hybrid:
        job = hybrid.get("text_index_job")
        lines.append(f"hybrid: {hybrid['rows']} passages, {hybrid['topics']} topics, ingest "
                     f"{hybrid['ingest_seconds']:.1f} s" + (f", text index job {job['seconds']:.1f} s" if job else ""))
        for r in hybrid["runs"]:
            ndcg_text = "n/a" if r["ndcg_at_k"] is None else f"{r['ndcg_at_k']:.3f}"
            recall_text = "" if r["recall_at_k"] is None else f"  recall@k {r['recall_at_k']:.3f}"
            lines.append(f"{r['state']:<9} {r['mode']:<6} k={r['top_k']:<5} {str(r['tenant']):<5} "
                         f"{r['eligible']:>7} rows  p50 {r['p50_ms']:7.1f} ms  p95 {r['p95_ms']:7.1f} ms  "
                         f"p99 {r['p99_ms']:7.1f} ms  ndcg@k {ndcg_text}{recall_text}")
        for threads, r in hybrid.get("hybrid_throughput", {}).items():
            lines.append(f"hybrid x{threads:<3} threads   {r['qps']:7.1f} qps   p50 {r['p50_ms']:7.1f} ms  "
                         f"p95 {r['p95_ms']:7.1f} ms")
    for segments, r in report.get("list_vectors_segments", {}).items():
        lines.append(f"list {segments:>2} segments     {r['vectors_per_s']:9.0f} vectors/s  "
                     f"({r['seconds']:.2f} s)")
    lines.append(f"report: {path}")
    print("\n".join(lines))
