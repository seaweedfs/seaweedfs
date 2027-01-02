"""End-to-end checks of PutRows and GetChannel against a real cluster.

The first cases hold on a table without ingestion enabled; the rest enable it from weed
shell, admit rows, run the row-ingest job on the worker and read the committed table with
DuckDB."""

import base64
from decimal import Decimal
import gzip
import hashlib
import io
import json
import threading
import time
import urllib.error
import urllib.request
import uuid
import zlib

from awscrt import checksums
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
from botocore.exceptions import ClientError
import fastavro
import pyarrow as pa
from pyiceberg.expressions import EqualTo
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import DecimalType, LongType, NestedField, UUIDType
import pytest

from conftest import CREDENTIALS, REGION, create_events_table, drop_bucket, unique

NOT_ENABLED = "row ingestion is not enabled for this table"
NO_CHANNEL = "channel does not exist"
ROWS = b'{"id":1,"label":"one"}\n{"id":2,"label":"two"}\n'
ALGORITHMS = ["CRC32", "CRC32C", "CRC64NVME", "SHA1", "SHA256"]


def checksum(algorithm, data):
    if algorithm == "CRC32":
        digest = zlib.crc32(data).to_bytes(4, "big")
    elif algorithm == "CRC32C":
        digest = checksums.crc32c(data).to_bytes(4, "big")
    elif algorithm == "CRC64NVME":
        digest = checksums.crc64nvme(data).to_bytes(8, "big")
    else:
        digest = hashlib.new(algorithm.lower(), data).digest()
    return base64.b64encode(digest).decode()


def refused(call, status, code, message=None):
    with pytest.raises(ClientError) as raised:
        call()
    error = raised.value.response
    assert error["ResponseMetadata"]["HTTPStatusCode"] == status, error
    assert error["Error"]["Code"] == code, error
    if message is not None:
        assert message in error["Error"]["Message"], error
    return error


def missing_arn(arn):
    return arn.rsplit("/", 1)[0] + "/missing"


def rewrite_put(client, rewrite):
    """Lets rewrite(request) change a PutRows request after botocore computed its checksum
    and before it is signed."""
    client.meta.events.register("before-sign.s3tables.PutRows", lambda request, **_: rewrite(request))
    return client


def checksum_headers(request):
    return {k.lower(): v for k, v in request.headers.items() if k.lower().startswith("x-amz-checksum-")}


def test_create_bucket_namespace_table(cluster, tables):
    bucket = unique("rows-sdk")
    bucket_arn = tables.create_table_bucket(name=bucket)["arn"]
    try:
        assert tables.get_table_bucket(tableBucketARN=bucket_arn)["name"] == bucket
        tables.create_namespace(tableBucketARN=bucket_arn, namespace=["ns"])
        assert ["ns"] in [n["namespace"] for n in tables.list_namespaces(tableBucketARN=bucket_arn)["namespaces"]]
        created = tables.create_table(tableBucketARN=bucket_arn, namespace="ns", name="events", format="ICEBERG",
                                      metadata={"iceberg": {"schema": {"fields": [
                                          {"name": "id", "type": "long", "required": True},
                                          {"name": "label", "type": "string"}]}}})
        table = tables.get_table(tableBucketARN=bucket_arn, namespace="ns", name="events")
        assert table["tableARN"] == created["tableARN"]
        assert table["tableARN"].endswith(f":bucket/{bucket}/table/ns/events")
        assert table["format"] == "ICEBERG"
        listed = tables.list_tables(tableBucketARN=bucket_arn, namespace="ns")["tables"]
        assert [t["tableARN"] for t in listed] == [table["tableARN"]]
        # The ARN GetTable returns goes to the unmodified SDK as is.
        refused(lambda: tables.put_rows(tableARN=table["tableARN"], payload=ROWS, payloadFormat="JSON"),
                400, "BadRequestException", NOT_ENABLED)
        refused(lambda: tables.get_channel(tableARN=table["tableARN"]), 404, "NotFoundException", NO_CHANNEL)
    finally:
        drop_bucket(tables, bucket_arn)


@pytest.mark.parametrize("payload_format", ["JSON", "AVRO"])
@pytest.mark.parametrize("channel", [None, "default"])
def test_put_rows_before_ingestion_is_enabled(tables, table, payload_format, channel):
    extra = {"channelId": channel} if channel else {}
    error = refused(lambda: tables.put_rows(tableARN=table["arn"], payload=ROWS, payloadFormat=payload_format, **extra),
                    400, "BadRequestException")
    assert error["Error"]["Message"] == NOT_ENABLED


@pytest.mark.parametrize("channel", [None, "default"])
def test_get_channel_before_first_admission(tables, table, channel):
    extra = {"channelId": channel} if channel else {}
    error = refused(lambda: tables.get_channel(tableARN=table["arn"], **extra), 404, "NotFoundException")
    assert error["Error"]["Message"] == NO_CHANNEL


def test_only_the_default_channel(tables, table):
    refused(lambda: tables.put_rows(tableARN=table["arn"], channelId="other", payload=ROWS, payloadFormat="JSON"),
            400, "BadRequestException", 'channelId must be "default"')
    refused(lambda: tables.get_channel(tableARN=table["arn"], channelId="other"),
            400, "BadRequestException", 'channelId must be "default"')


def test_missing_table_and_bucket(tables, table):
    for arn in (missing_arn(table["arn"]), table["arn"].replace(table["bucket"], unique("rows-absent"))):
        refused(lambda: tables.put_rows(tableARN=arn, payload=ROWS, payloadFormat="JSON"),
                404, "NotFoundException", "table not found")
        refused(lambda: tables.get_channel(tableARN=arn), 404, "NotFoundException", "table not found")


def test_bucket_arn_is_not_a_table(tables, table):
    refused(lambda: tables.put_rows(tableARN=table["bucket_arn"], payload=ROWS, payloadFormat="JSON"),
            400, "BadRequestException", "tableArn is not a table ARN")


def test_permissions(cluster, table):
    writer, partial, putonly = (cluster.client("s3tables", user) for user in ("writer", "partial", "putonly"))
    absent = missing_arn(table["arn"])

    refused(lambda: writer.put_rows(tableARN=table["arn"], payload=ROWS, payloadFormat="JSON"),
            400, "BadRequestException", NOT_ENABLED)
    refused(lambda: writer.get_channel(tableARN=table["arn"]), 404, "NotFoundException", NO_CHANNEL)
    refused(lambda: writer.put_rows(tableARN=absent, payload=ROWS, payloadFormat="JSON"),
            404, "NotFoundException", "table not found")

    # Without UpdateTableMetadataLocation and GetChannel the caller learns nothing,
    # not even whether the table exists.
    for arn in (table["arn"], absent):
        refused(lambda: partial.put_rows(tableARN=arn, payload=ROWS, payloadFormat="JSON"),
                403, "AccessDeniedException", "not authorized to perform PutRows on this table")
        refused(lambda: partial.get_channel(tableARN=arn),
                403, "AccessDeniedException", "not authorized to perform GetChannel on this table")

    refused(lambda: putonly.put_rows(tableARN=table["arn"], payload=ROWS, payloadFormat="JSON"),
            400, "BadRequestException", NOT_ENABLED)
    refused(lambda: putonly.get_channel(tableARN=table["arn"]),
            403, "AccessDeniedException", "not authorized to perform GetChannel on this table")

    forged = cluster.client("s3tables", "writer")
    forged._request_signer._credentials = Credentials("writer", "not-the-secret")
    refused(lambda: forged.put_rows(tableARN=table["arn"], payload=ROWS, payloadFormat="JSON"), 403,
            "AccessDeniedException")


@pytest.mark.parametrize("algorithm", ALGORITHMS)
def test_sdk_checksum_is_verified(cluster, table, algorithm):
    """Each SDK checksum reaches the gateway in its header and passes verification; the
    put then stops only because ingestion is off."""
    sent = {}
    client = rewrite_put(cluster.client("s3tables"), lambda request: sent.update(checksum_headers(request)))
    refused(lambda: client.put_rows(tableARN=table["arn"], payload=ROWS, payloadFormat="JSON",
                                    checksumAlgorithm=algorithm),
            400, "BadRequestException", NOT_ENABLED)
    assert sent == {f"x-amz-checksum-{algorithm.lower()}": checksum(algorithm, ROWS)}


@pytest.mark.parametrize("algorithm", ALGORITHMS)
def test_wrong_checksum_is_refused(cluster, table, algorithm):
    def corrupt(request):
        request.headers.replace_header(f"x-amz-checksum-{algorithm.lower()}", checksum(algorithm, ROWS + b"x"))
    client = rewrite_put(cluster.client("s3tables"), corrupt)
    refused(lambda: client.put_rows(tableARN=table["arn"], payload=ROWS, payloadFormat="JSON",
                                    checksumAlgorithm=algorithm),
            400, "BadRequestException", "payload checksum does not match")


def test_missing_checksum_is_refused(cluster, table):
    def strip(request):
        for header in list(request.headers.keys()):
            if header.lower().startswith(("x-amz-checksum-", "x-amz-sdk-checksum-")):
                del request.headers[header]
    client = rewrite_put(cluster.client("s3tables"), strip)
    refused(lambda: client.put_rows(tableARN=table["arn"], payload=ROWS, payloadFormat="JSON"),
            400, "BadRequestException", "a payload checksum is required")


@pytest.mark.parametrize("body, message", [(gzip.compress(ROWS), NOT_ENABLED),
                                           (b"not gzip", "payload is not valid gzip")],
                         ids=["gzip", "not-gzip"])
def test_gzip_payload(cluster, table, body, message):
    """The checksum covers the payload as sent; the gateway expands it afterwards."""
    def compress(request):
        request.data = body
        request.headers["Content-Encoding"] = "gzip"
        request.headers.replace_header("x-amz-checksum-crc32", checksum("CRC32", body))
        if "Content-Length" in request.headers:
            request.headers.replace_header("Content-Length", str(len(body)))
    client = rewrite_put(cluster.client("s3tables"), compress)
    refused(lambda: client.put_rows(tableARN=table["arn"], payload=ROWS, payloadFormat="JSON",
                                    checksumAlgorithm="CRC32"),
            400, "BadRequestException", message)


def trailer_put(cluster, table_arn, payload, trailer_value, algorithm="CRC32C"):
    """POST /tables/rows with an unsigned aws-chunked body whose checksum is a trailer,
    the way SDKs stream a payload over HTTPS."""
    name = f"x-amz-checksum-{algorithm.lower()}"
    body = (f"{len(payload):x}\r\n".encode() + payload + b"\r\n0\r\n"
            + f"{name}:{trailer_value}\r\n\r\n".encode())
    url = f"{cluster.endpoint}/tables/rows?tableArn={urllib.request.quote(table_arn, safe='')}"
    request = AWSRequest("POST", url, data=body, headers={
        "Content-Encoding": "aws-chunked",
        "X-Amz-Content-Sha256": "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
        "X-Amz-Decoded-Content-Length": str(len(payload)),
        "X-Amz-Trailer": name,
        "X-Amz-Payload-Format": "JSON",
        "Content-Type": "application/octet-stream",
    })
    SigV4Auth(Credentials("admin", CREDENTIALS["admin"]), "s3tables", REGION).add_auth(request)
    headers = dict(request.prepare().headers)
    try:
        with urllib.request.urlopen(urllib.request.Request(url, data=body, method="POST", headers=headers),
                                    timeout=30) as response:
            return response.status, response.read().decode()
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


def test_trailer_checksum(cluster, table):
    status, body = trailer_put(cluster, table["arn"], ROWS, checksum("CRC32C", ROWS))
    assert status == 400 and NOT_ENABLED in body, body
    status, body = trailer_put(cluster, table["arn"], ROWS, checksum("CRC32C", ROWS + b"x"))
    assert status == 400 and "BadRequestException" in body and "checksum" in body, body


def test_routes_beside_s3_objects_named_tables(tables, s3, table):
    """An S3 bucket named tables with objects rows and channel stays ordinary: object
    requests reach the objects, and row ingestion requests never touch them."""
    try:
        s3.create_bucket(Bucket="tables")
    except ClientError as e:
        assert e.response["Error"]["Code"] in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"), e
    try:
        for key in ("rows", "channel"):
            s3.put_object(Bucket="tables", Key=key, Body=f"object {key}".encode())
        refused(lambda: tables.put_rows(tableARN=table["arn"], payload=ROWS, payloadFormat="JSON"),
                400, "BadRequestException", NOT_ENABLED)
        refused(lambda: tables.get_channel(tableARN=table["arn"]), 404, "NotFoundException", NO_CHANNEL)
        for key in ("rows", "channel"):
            assert s3.get_object(Bucket="tables", Key=key)["Body"].read() == f"object {key}".encode()
            assert s3.head_object(Bucket="tables", Key=key)["ContentLength"] == len(f"object {key}")
        assert sorted(o["Key"] for o in s3.list_objects_v2(Bucket="tables")["Contents"]) == ["channel", "rows"]
    finally:
        for key in ("rows", "channel"):
            s3.delete_object(Bucket="tables", Key=key)
        s3.delete_bucket(Bucket="tables")


def eventually(check, what, timeout=60):
    """The master learns of moved and deleted volumes from heartbeats, a moment after the
    shell command returns."""
    deadline = time.monotonic() + timeout
    while not check():
        assert time.monotonic() < deadline, f"timed out waiting for {what}"
        time.sleep(1)


def append_rows(catalog, table, start, count):
    iceberg = catalog(table["bucket"]).load_table((table["namespace"], table["name"]))
    rows = [(i, f"row-{i}-" + "x" * (i % 89)) for i in range(start, start + count)]
    iceberg.append(pa.Table.from_pylist([{"id": i, "label": label} for i, label in rows],
                                        schema=iceberg.schema().as_arrow()))
    return rows


def test_volume_moves_and_ec_keep_iceberg_readable(cluster, tables, table, catalog, read_table):
    """Ordinary Iceberg data in a table bucket stays readable by an independent reader
    after volume.move, volume.balance, ec.encode and ec.rebuild of the bucket's collection."""
    collection = table["bucket"]
    expected = []
    for batch in range(3):
        expected += append_rows(catalog, table, batch * 20000, 20000)
    assert read_table(table) == expected

    data = cluster.chunk_volumes(f"/buckets/{collection}/{table['namespace']}")
    volumes = cluster.collection_volumes(collection)
    assert data and data <= set(volumes), (data, volumes)
    for vid in sorted(data):
        target = next(s for s in cluster.volumes if s not in volumes[vid])
        source = cluster.volumes[volumes[vid][0]]
        cluster.shell(f"volume.move -volumeId={vid} -source={source} -target={cluster.volumes[target]}")
        eventually(lambda: cluster.collection_volumes(collection).get(vid) == [target], f"volume {vid} on {target} only")
    assert read_table(table) == expected

    cluster.shell(f"volume.balance -collection={collection} -volumeBy=ALL -apply")
    assert read_table(table) == expected

    encoded = sorted(data)
    cluster.shell(f"ec.encode -collection={collection} -volumeIds={','.join(map(str, encoded))} -force")
    def shard_ids():
        shards = cluster.collection_ec_shards(collection)
        return {vid: sorted(s for held in shards.get(vid, {}).values() for s in held) for vid in encoded}
    def encoded_fully():
        return (not set(encoded) & set(cluster.collection_volumes(collection)) and
                all(ids == list(range(14)) for ids in shard_ids().values()))
    eventually(encoded_fully, f"volumes {encoded} replaced by all 14 EC shards")
    assert read_table(table) == expected

    lost = [0, 13]
    for vid in encoded:
        cluster.shell(f"ec.shard.unmount -volumeId={vid} -shardId={','.join(map(str, lost))} -delete -apply")
    eventually(lambda: all(ids == [s for s in range(14) if s not in lost] for ids in shard_ids().values()),
               f"shards {lost} of volumes {encoded} deleted")
    assert read_table(table) == expected

    cluster.shell(f"ec.rebuild -collection={collection} -apply")
    eventually(encoded_fully, f"shards {lost} of volumes {encoded} rebuilt")
    assert read_table(table) == expected

    expected += append_rows(catalog, table, 60000, 5000)
    assert read_table(table) == expected
    refused(lambda: tables.put_rows(tableARN=table["arn"], payload=ROWS, payloadFormat="JSON"),
            400, "BadRequestException", NOT_ENABLED)


# Ingestion enabled: admission (phase 6), the row-ingest worker (phase 7) and the fence (phase 8).


def json_rows(ids, extra=False):
    return b"".join(json.dumps({"id": i, "label": label(i), **({"extra": f"x{i}"} if extra else {})},
                               separators=(",", ":")).encode() + b"\n" for i in ids)


def avro_rows(ids, codec="null", by_field_id=False):
    """An Avro object container; with by_field_id the label field is renamed and mapped to the
    table's column by its Iceberg field id."""
    name = "renamed" if by_field_id else "label"
    label_field = {"name": name, "type": ["null", "string"], **({"field-id": 2} if by_field_id else {})}
    schema = fastavro.parse_schema({"type": "record", "name": "r", "fields": [
        {"name": "id", "type": "long", **({"field-id": 1} if by_field_id else {})}, label_field]})
    out = io.BytesIO()
    fastavro.writer(out, schema, [{"id": i, name: label(i)} for i in ids], codec=codec)
    return out.getvalue()


def label(i):
    """Hash digests, so batches stay large after compression and fill the small test volumes."""
    return f"row-{i}-" + "".join(base64.b64encode(hashlib.sha256(f"{i}/{k}".encode()).digest()).decode()
                                 for k in range(5))


def put(tables, table, ids, payload_format="JSON", payload=None, **extra):
    payload = payload if payload is not None else json_rows(ids) if payload_format == "JSON" else avro_rows(ids)
    accepted = tables.put_rows(tableARN=table["arn"], payload=payload, payloadFormat=payload_format, **extra)
    assert accepted["acceptedRows"] == len(ids), accepted
    return list(ids)


def buffered(tables, table):
    channel = tables.get_channel(tableARN=table["arn"])
    assert channel["state"] == "active", channel
    return channel["approximateNumberOfBufferedRows"]


def commit(cluster, table):
    completion = cluster.commit(table)
    assert completion.get("success"), completion
    return int(completion["result"]["output_values"]["rows_committed"]["int64_value"])


def drain(cluster, tables, table):
    deadline = time.monotonic() + 120
    while buffered(tables, table):
        assert time.monotonic() < deadline, "the worker did not drain the channel"
        commit(cluster, table)


def committed_ids(read_table, table):
    """Every id of the table's current snapshot, duplicates included."""
    return [row[0] for row in read_table(table, columns="id, label")]


def assert_exactly_once(read_table, table, acked):
    rows = read_table(table, columns="id, label")
    assert [r[0] for r in rows] == sorted(acked), "committed rows differ from the acknowledged ones"
    assert all(r[1] == label(r[0]) for r in rows)


@pytest.fixture
def ingesting(cluster, table):
    """The table with row ingestion enabled from weed shell."""
    return {**table, "root": cluster.enable(table)}


def test_enable_from_shell(cluster, tables, table):
    root = cluster.enable(table)
    status = cluster.shell(f"s3tables.ingest.status -table {table['arn']}")
    assert "enabled: true" in status and f"root {root}" in status, status
    # The channel appears with the first admitted batch.
    refused(lambda: tables.get_channel(tableARN=table["arn"]), 404, "NotFoundException", NO_CHANNEL)
    put(tables, table, [1, 2])
    assert buffered(tables, table) == 2


@pytest.mark.parametrize("payload_format, payload", [
    ("JSON", None), ("AVRO", "null"), ("AVRO", "deflate"), ("AVRO", "field-id")])
def test_put_rows_admits_batch(cluster, tables, ingesting, read_table, payload_format, payload):
    ids = list(range(1, 101))
    if payload_format == "AVRO":
        payload = avro_rows(ids, codec="null" if payload == "field-id" else payload, by_field_id=payload == "field-id")
    acked = put(tables, ingesting, ids, payload_format, payload)
    assert buffered(tables, ingesting) == len(ids)
    assert commit(cluster, ingesting) == len(ids)
    assert_exactly_once(read_table, ingesting, acked)


def test_put_rows_admits_with_every_checksum(cluster, tables, ingesting, read_table):
    acked, first = [], 1
    for algorithm in ALGORITHMS:
        acked += put(tables, ingesting, range(first, first + 3), checksumAlgorithm=algorithm)
        first += 3
    gzipped = list(range(first, first + 3))
    def compress(request):
        body = gzip.compress(json_rows(gzipped))
        request.data = body
        request.headers["Content-Encoding"] = "gzip"
        request.headers.replace_header("x-amz-checksum-crc32", checksum("CRC32", body))
        if "Content-Length" in request.headers:
            request.headers.replace_header("Content-Length", str(len(body)))
    acked += put(rewrite_put(cluster.client("s3tables"), compress), ingesting, gzipped, checksumAlgorithm="CRC32")
    trailed = list(range(first + 3, first + 6))
    status, body = trailer_put(cluster, ingesting["arn"], json_rows(trailed), checksum("CRC32C", json_rows(trailed)))
    assert status == 200 and json.loads(body)["acceptedRows"] == 3, body
    acked += trailed
    assert buffered(tables, ingesting) == len(acked)
    drain(cluster, tables, ingesting)
    assert_exactly_once(read_table, ingesting, acked)


def test_bad_rows_are_refused_whole(tables, ingesting):
    refused(lambda: tables.put_rows(tableARN=ingesting["arn"], payloadFormat="JSON",
                                    payload=json_rows([1, 2]) + b'{"id":"three"}\n'), 400, "BadRequestException")
    refused(lambda: tables.put_rows(tableARN=ingesting["arn"], payloadFormat="JSON", payload=b'{"label":"no id"}\n'),
            400, "BadRequestException")
    refused(lambda: tables.get_channel(tableARN=ingesting["arn"]), 404, "NotFoundException", NO_CHANNEL)


def test_get_channel_counts_buffered_rows(cluster, tables, ingesting):
    put(tables, ingesting, range(1, 4))
    put(tables, ingesting, range(4, 8), "AVRO")
    assert buffered(tables, ingesting) == 7
    assert commit(cluster, ingesting) == 7
    assert buffered(tables, ingesting) == 0
    put(tables, ingesting, range(8, 10))
    assert buffered(tables, ingesting) == 2


def test_permissions_with_ingestion_enabled(cluster, ingesting):
    writer, partial, putonly = (cluster.client("s3tables", user) for user in ("writer", "partial", "putonly"))
    put(writer, ingesting, [1])
    assert buffered(writer, ingesting) == 1
    refused(lambda: partial.put_rows(tableARN=ingesting["arn"], payload=json_rows([2]), payloadFormat="JSON"),
            403, "AccessDeniedException", "not authorized to perform PutRows on this table")
    put(putonly, ingesting, [2])
    refused(lambda: putonly.get_channel(tableARN=ingesting["arn"]),
            403, "AccessDeniedException", "not authorized to perform GetChannel on this table")


def test_worker_commits_every_row_once(cluster, tables, ingesting, read_table):
    acked = []
    for start in range(0, 2000, 250):
        acked += put(tables, ingesting, range(start, start + 250), "AVRO" if start % 500 else "JSON")
    assert commit(cluster, ingesting) == len(acked)
    assert commit(cluster, ingesting) == 0, "a second run must not append the batches again"
    assert_exactly_once(read_table, ingesting, acked)
    status = cluster.shell(f"s3tables.ingest.status -table {ingesting['arn']}")
    assert f"committed: sequence 8, {len(acked)} rows" in status, status


def test_partitioned_by_two_uuids_and_two_decimals(cluster, tables, table, catalog, read_table):
    """PyIceberg does not read a manifest in which a partition field refers to the type of another."""
    ids = range(4)
    columns = {"u1": UUIDType(), "u2": UUIDType(), "d1": DecimalType(9, 2), "d2": DecimalType(30, 4)}
    schema = Schema(NestedField(1, "id", LongType(), required=True),
                    *(NestedField(i, name, typ, required=False) for i, (name, typ) in enumerate(columns.items(), 2)))
    spec = PartitionSpec(*(PartitionField(i, 998 + i, IdentityTransform(), name) for i, name in enumerate(columns, 2)))
    catalog(table["bucket"]).create_table(("ns", "parts"), schema, partition_spec=spec, properties={"format-version": "2"})
    arn = tables.get_table(tableBucketARN=table["bucket_arn"], namespace="ns", name="parts")["tableARN"]
    parts = {**table, "name": "parts", "arn": arn}
    cluster.enable(parts)

    want = [(i, uuid.UUID(int=i), uuid.UUID(int=2**127 + i), Decimal(i - 2).scaleb(-2), Decimal(10**20 * (i - 1)).scaleb(-4))
            for i in ids]
    put(tables, parts, ids, payload="".join(
        f'{{"id":{i},"u1":"{u1}","u2":"{u2}","d1":"{d1}","d2":"{d2}"}}\n' for i, u1, u2, d1, d2 in want).encode())
    assert commit(cluster, parts) == len(ids)

    loaded = catalog(table["bucket"]).load_table(("ns", "parts"))
    partitions = sorted((task.file.partition for task in loaded.scan().plan_files()), key=lambda p: p[3])
    assert [tuple(p[i] for i in range(4)) for p in partitions] == [row[1:] for row in want]
    found = loaded.scan(row_filter=EqualTo("d1", want[3][3])).to_arrow()
    assert found.column("id").to_pylist() == [3]
    assert read_table(parts) == want


def test_client_resubmission_appends_twice(cluster, tables, ingesting, read_table):
    """A client that retries a put whose response it lost submits its rows again; both
    copies are committed, as on AWS."""
    put(tables, ingesting, [1, 2])
    put(tables, ingesting, [1, 2])
    drain(cluster, tables, ingesting)
    assert committed_ids(read_table, ingesting) == [1, 1, 2, 2]


def admit_batches(tables, table, batches, rows=2000, first=0):
    acked = []
    for b in range(batches):
        acked += put(tables, table, range(first + b * rows, first + (b + 1) * rows), "AVRO" if b % 2 else "JSON")
    return acked


def batch_volumes(cluster, ingesting):
    vids = cluster.chunk_volumes(ingesting["root"])
    volumes = cluster.collection_volumes(ingesting["bucket"])
    assert vids and vids <= set(volumes), (vids, volumes)
    return {vid: volumes[vid] for vid in sorted(vids)}


@pytest.mark.parametrize("operation", ["volume.move", "volume.balance", "ec.encode"])
def test_pending_rows_survive_volume_maintenance(cluster, tables, ingesting, read_table, operation):
    """Admitted, not yet committed batches in the table bucket's collection survive moving,
    balancing and erasure coding their volumes, and commit exactly once afterwards."""
    collection = ingesting["bucket"]
    acked = admit_batches(tables, ingesting, 12 if operation == "volume.balance" else 8, rows=4000)
    held = batch_volumes(cluster, ingesting)

    if operation in ("volume.move", "volume.balance"):
        # balance needs an imbalance to act on: gather the whole collection on one server first
        gather = next(iter(cluster.volumes)) if operation == "volume.balance" else None
        for vid, servers in (cluster.collection_volumes(collection) if gather else held).items():
            target = gather or next(s for s in cluster.volumes if s not in servers)
            if servers == [target]:
                continue
            cluster.shell(f"volume.move -volumeId={vid} -source={cluster.volumes[servers[0]]} "
                          f"-target={cluster.volumes[target]}")
            eventually(lambda: cluster.collection_volumes(collection).get(vid) == [target], f"volume {vid} on {target}")
        if operation == "volume.balance":
            before = cluster.collection_volumes(collection)
            cluster.shell(f"volume.balance -collection={collection} -volumeBy=ALL -apply")
            eventually(lambda: cluster.collection_volumes(collection) != before, "volume.balance moving a volume")
    else:
        encoded = sorted(held)
        cluster.shell(f"ec.encode -collection={collection} -volumeIds={','.join(map(str, encoded))} -force")
        def shard_ids():
            shards = cluster.collection_ec_shards(collection)
            return {vid: sorted(s for h in shards.get(vid, {}).values() for s in h) for vid in encoded}
        eventually(lambda: not set(encoded) & set(cluster.collection_volumes(collection)) and
                   all(ids == list(range(14)) for ids in shard_ids().values()), f"volumes {encoded} EC encoded")
        lost = [0, 13]
        for vid in encoded:
            cluster.shell(f"ec.shard.unmount -volumeId={vid} -shardId={','.join(map(str, lost))} -delete -apply")
        eventually(lambda: all(ids == [s for s in range(14) if s not in lost] for ids in shard_ids().values()),
                   f"shards {lost} of volumes {encoded} deleted")
        cluster.shell(f"ec.rebuild -collection={collection} -apply")
        eventually(lambda: all(ids == list(range(14)) for ids in shard_ids().values()), "shards rebuilt")

    assert buffered(tables, ingesting) == len(acked)
    acked += admit_batches(tables, ingesting, 2, rows=4000, first=len(acked))
    drain(cluster, tables, ingesting)
    assert_exactly_once(read_table, ingesting, acked)


def test_volume_server_restart_with_pending_batches(cluster, tables, table, read_table):
    """With batches replicated on two racks, restarting a server holding a replica before the
    commit, or committing while one is down, loses and duplicates nothing."""
    ingesting = {**table, "root": cluster.enable(table, "-replication=010")}
    acked = admit_batches(tables, ingesting, 3)
    held = batch_volumes(cluster, ingesting)
    assert all(len(servers) == 2 for servers in held.values()), held
    cluster.restart_volume(next(iter(held.values()))[0])
    assert buffered(tables, ingesting) == len(acked)
    assert commit(cluster, ingesting) == len(acked)
    assert_exactly_once(read_table, ingesting, acked)

    more = admit_batches(tables, ingesting, 3, first=len(acked))
    new = {vid: servers for vid, servers in batch_volumes(cluster, ingesting).items()}
    down = next(iter(new.values()))[0]
    name = f"volume{list(cluster.volumes).index(down)}"
    cluster.stop(name)
    try:
        assert commit(cluster, ingesting) == len(more)
    finally:
        cluster.restart_volume(down)
    acked += more
    assert buffered(tables, ingesting) == 0
    assert_exactly_once(read_table, ingesting, acked)


def test_rest_schema_change_racing_admission(cluster, tables, ingesting, catalog, read_table):
    """An Iceberg REST commit closes the channel, waits for the rows admitted before it and
    commits; producers see 503 meanwhile and every acknowledged row lands exactly once."""
    from pyiceberg.exceptions import CommitFailedException
    from pyiceberg.types import StringType

    stop, acked, refusals = threading.Event(), [], []

    def produce():
        producer = cluster.client("s3tables")
        for first in range(1, 301, 5):
            ids = list(range(first, first + 5))
            while not stop.is_set():
                try:
                    put(producer, ingesting, ids)
                    acked.extend(ids)
                    break
                except ClientError as e:
                    assert e.response["Error"]["Code"] == "ServiceUnavailableException", e.response
                    refusals.append(first)
                    time.sleep(0.02)

    def work():
        while not stop.is_set():
            cluster.commit(ingesting)
            time.sleep(0.1)

    threads = [threading.Thread(target=produce), threading.Thread(target=work)]
    for t in threads:
        t.start()
    try:
        eventually(lambda: len(acked) >= 50, "producer admitting rows", timeout=60)
        conflicts = 0
        while True:
            try:
                with catalog(ingesting["bucket"]).load_table(("ns", "events")).update_schema() as update:
                    update.add_column("extra", StringType())
                break
            except CommitFailedException:
                conflicts += 1
                assert conflicts < 60, "the schema change never committed"
                time.sleep(0.2)
        threads[0].join(timeout=120)
    finally:
        stop.set()
        for t in threads:
            t.join(timeout=120)
    accepted = tables.put_rows(tableARN=ingesting["arn"], payload=json_rows([100000], extra=True), payloadFormat="JSON")
    assert accepted["acceptedRows"] == 1
    drain(cluster, tables, ingesting)
    rows = read_table(ingesting, columns="id, label, extra")
    assert [r[0] for r in rows] == sorted(acked + [100000])
    assert rows[-1] == (100000, label(100000), "x100000")
    print(f"{len(acked)} rows acknowledged, {len(refusals)} puts turned away, {conflicts} commits refused")


def test_rename_keeps_the_channel(cluster, tables, ingesting, read_table):
    put(tables, ingesting, [1, 2])
    worker = threading.Timer(0.3, cluster.commit, args=(ingesting,))
    worker.start()
    try:
        # rows pending: the rename waits for the worker to commit them
        tables.rename_table(tableBucketARN=ingesting["bucket_arn"], namespace="ns", name="events", newName="renamed")
    finally:
        worker.join()
    renamed = {**ingesting, "name": "renamed",
               "arn": tables.get_table(tableBucketARN=ingesting["bucket_arn"], namespace="ns", name="renamed")["tableARN"]}
    assert f"root {ingesting['root']}" in cluster.shell(f"s3tables.ingest.status -table {renamed['arn']}")
    put(tables, renamed, [3])
    assert commit(cluster, renamed) == 1
    assert buffered(tables, renamed) == 0
    assert_exactly_once(read_table, renamed, [1, 2, 3])


def test_delete_and_recreate_starts_a_new_channel(cluster, tables, ingesting, catalog, read_table):
    put(tables, ingesting, [1, 2, 3])
    tables.delete_table(tableBucketARN=ingesting["bucket_arn"], namespace="ns", name="events")
    with pytest.raises(urllib.error.HTTPError) as gone:
        urllib.request.urlopen(f"{cluster.filer_http}{ingesting['root']}/", timeout=10)
    assert gone.value.code == 404

    create_events_table(catalog, ingesting["bucket"])
    refused(lambda: tables.get_channel(tableARN=ingesting["arn"]), 404, "NotFoundException", NO_CHANNEL)
    refused(lambda: tables.put_rows(tableARN=ingesting["arn"], payload=json_rows([4]), payloadFormat="JSON"),
            400, "BadRequestException", NOT_ENABLED)
    fresh = {**ingesting, "root": cluster.enable(ingesting)}
    assert fresh["root"] != ingesting["root"]
    put(tables, fresh, [4, 5])
    assert commit(cluster, fresh) == 2
    assert_exactly_once(read_table, fresh, [4, 5])


def test_disable_drains_then_reenable_continues(cluster, tables, ingesting, read_table):
    put(tables, ingesting, [1, 2])
    ok, output = cluster.shell(f"s3tables.ingest.disable -table {ingesting['arn']} -timeout 1s", check=False)
    assert not ok and "not committed" in output, output
    put(tables, ingesting, [3])

    drain(cluster, tables, ingesting)
    assert "row ingestion disabled" in cluster.shell(f"s3tables.ingest.disable -table {ingesting['arn']}")
    assert "enabled: false" in cluster.shell(f"s3tables.ingest.status -table {ingesting['arn']}")
    refused(lambda: tables.put_rows(tableARN=ingesting["arn"], payload=json_rows([4]), payloadFormat="JSON"),
            400, "BadRequestException", NOT_ENABLED)

    assert cluster.enable(ingesting) == ingesting["root"]
    put(tables, ingesting, [4])
    drain(cluster, tables, ingesting)
    assert_exactly_once(read_table, ingesting, [1, 2, 3, 4])
