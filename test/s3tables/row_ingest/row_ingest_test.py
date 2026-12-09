"""End-to-end checks of PutRows and GetChannel against a real cluster.

Ingestion is not enabled on any table yet, so a put stops after its checks with
BadRequestException and a table has no channel. The skipped cases name the phase of
the row-ingestion plan that makes them observable."""

import base64
import gzip
import hashlib
import time
import urllib.error
import urllib.request
import zlib

from awscrt import checksums
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
from botocore.exceptions import ClientError
import pyarrow as pa
import pytest

from conftest import CREDENTIALS, REGION, drop_bucket, unique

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

    cluster.shell(f"volume.balance -collection={collection} -apply")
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


@pytest.mark.skip(reason="phase 6: durable admission")
@pytest.mark.parametrize("payload_format", ["JSON", "AVRO"])
def test_put_rows_admits_batch(tables, table, payload_format):
    pass


@pytest.mark.skip(reason="phase 6: durable admission")
@pytest.mark.parametrize("algorithm", ALGORITHMS)
def test_put_rows_admits_with_every_checksum(tables, table, algorithm):
    pass


@pytest.mark.skip(reason="phase 6: durable admission")
def test_get_channel_reports_buffered_rows(tables, table):
    pass


@pytest.mark.skip(reason="phase 6: durable admission")
def test_gateway_restart_keeps_acknowledged_batch(cluster, tables, table):
    pass


@pytest.mark.skip(reason="phase 6: durable admission")
def test_volume_replica_loss_around_publication(cluster, tables, table):
    pass


@pytest.mark.skip(reason="phase 6: durable admission")
def test_full_ring_pages_and_keeps_admission_open(cluster, tables, table):
    pass


@pytest.mark.skip(reason="phase 7: row-ingest worker")
def test_worker_commit_is_readable_by_duckdb(tables, table, read_table):
    pass


@pytest.mark.skip(reason="phase 7: row-ingest worker")
def test_worker_replay_appends_each_batch_once(cluster, tables, table, read_table):
    pass


@pytest.mark.skip(reason="phase 7: row-ingest worker")
@pytest.mark.parametrize("operation", ["volume.move", "volume.balance", "ec.encode"])
def test_pending_rows_survive_volume_maintenance(cluster, tables, table, read_table, operation):
    pass


@pytest.mark.skip(reason="phase 8: fence handshake and enable")
def test_enable_and_disable_ingestion_from_shell(cluster, tables, table):
    pass


@pytest.mark.skip(reason="phase 8: fence handshake and enable")
def test_rest_commit_racing_admission(cluster, tables, table, catalog, read_table):
    pass


@pytest.mark.skip(reason="phase 8: fence handshake and enable")
def test_delete_and_recreate_table_starts_a_new_channel(tables, table):
    pass
