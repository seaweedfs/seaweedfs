import contextlib
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

import boto3
from botocore.config import Config
import pytest

HERE = Path(__file__).resolve().parent
REGION = "us-east-1"
VOLUME_SERVERS = 3
CREDENTIALS = {
    "admin": "admin-secret",
    "writer": "writer-secret",
    "partial": "partial-secret",
    "putonly": "putonly-secret",
}


def volume_impls():
    impls = os.environ.get("VOLUME_SERVER_IMPL", "go,rust").split(",")
    if not set(impls) <= {"go", "rust"}:
        raise ValueError(f"invalid VOLUME_SERVER_IMPL {impls}")
    return impls


def binary(variable, name):
    path = Path(os.environ.get(variable, str(HERE / name))).resolve()
    if not path.is_file() or not os.access(path, os.X_OK):
        pytest.fail(f"Missing executable {path}; run make build or set {variable}")
    return str(path)


def wait_for(check, processes, message, timeout=60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for name, process in processes.items():
            if process.poll() is not None:
                pytest.fail(f"{name} exited with {process.returncode}; {message}")
        try:
            if check():
                return
        except (OSError, urllib.error.URLError, ValueError):
            pass
        time.sleep(0.2)
    pytest.fail(message)


def listening(port):
    with socket.create_connection(("127.0.0.1", port), timeout=0.5):
        return True


def http_json(url):
    with urllib.request.urlopen(url, timeout=2) as response:
        return json.load(response)


def http_ready(url):
    try:
        with urllib.request.urlopen(url, timeout=1):
            return True
    except urllib.error.HTTPError:
        return True


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=10)


def free_ports(count):
    with contextlib.ExitStack() as stack:
        ports = []
        for _ in range(count):
            sock = stack.enter_context(socket.socket())
            sock.bind(("127.0.0.1", 0))
            ports.append(sock.getsockname()[1])
        return ports


class Cluster:
    def __init__(self, impl, directory, weed, master, filer, filer_http, s3, iceberg, volumes, processes):
        self.impl = impl
        self.directory = directory
        self.weed = weed
        self.master = master
        self.filer = filer
        self.filer_http = filer_http
        self.endpoint = f"http://127.0.0.1:{s3}"
        self.iceberg = f"http://127.0.0.1:{iceberg}"
        self.volumes = volumes  # volume.list names a server by ip:port; shell commands want ip:port.grpc
        self.processes = processes

    def client(self, service, user="admin"):
        return boto3.client(service, endpoint_url=self.endpoint, region_name=REGION,
                            aws_access_key_id=user, aws_secret_access_key=CREDENTIALS[user],
                            config=Config(connect_timeout=5, read_timeout=60, retries={"max_attempts": 0},
                                          s3={"addressing_style": "path"}))

    def shell(self, *commands):
        """Runs weed shell commands under the shell lock and returns their output."""
        script = ["lock", *commands, "unlock"]
        result = subprocess.run(
            [self.weed, "shell", f"-master={self.master}", f"-filer={self.filer}"],
            input="\n".join(script) + "\nexit\n", capture_output=True, text=True, timeout=600,
            cwd=self.directory)
        with (self.directory / "shell.log").open("a") as log:
            log.write(f"$ {commands}\n{result.stdout}{result.stderr}\n")
        if result.returncode != 0 or re.search(r"(?m)^(error|unknown command)", result.stderr):
            raise AssertionError(f"weed shell {commands} failed ({result.returncode}):\n{result.stdout}{result.stderr}")
        return result.stdout

    def topology(self):
        """Volumes and EC shards by server, parsed from volume.list."""
        servers, node = {}, None
        for line in self.shell("volume.list -v 5").splitlines():
            if m := re.match(r"\s*DataNode (\S+) \w+\(", line):
                node = servers.setdefault(m.group(1), {"volumes": {}, "ec": {}})
            elif node is None:
                continue
            elif m := re.match(r"\s*volume Id:(\d+),.*Collection:([^,]*),", line):
                node["volumes"][int(m.group(1))] = m.group(2)
            elif m := re.match(r"\s*ec volume id:(\d+) collection:(\S*) shards:\[([\d ]*)\]", line):
                node["ec"][int(m.group(1))] = (m.group(2), [int(x) for x in m.group(3).split()])
        return servers

    def chunk_volumes(self, directory):
        """The volume ids holding the chunks of every file under a filer directory."""
        vids, last = set(), ""
        while True:
            request = urllib.request.Request(
                f"{self.filer_http}{directory.rstrip('/')}/?limit=1000&lastFileName={urllib.parse.quote(last)}",
                headers={"Accept": "application/json"})
            with urllib.request.urlopen(request, timeout=10) as response:
                listing = json.load(response)
            for entry in listing.get("Entries") or []:
                if entry.get("Mode", 0) & 0o20000000000:
                    vids |= self.chunk_volumes(entry["FullPath"])
                for chunk in entry.get("chunks") or []:
                    vids.add(int(chunk["file_id"].split(",")[0]))
            if not listing.get("ShouldDisplayLoadMore"):
                return vids
            last = listing["LastFileName"]

    def collection_volumes(self, collection):
        """Maps each normal volume of collection to the servers holding it."""
        held = {}
        for server, contents in self.topology().items():
            for vid, name in contents["volumes"].items():
                if name == collection:
                    held.setdefault(vid, []).append(server)
        return held

    def collection_ec_shards(self, collection):
        """Maps each EC volume of collection to its shard ids by server."""
        held = {}
        for server, contents in self.topology().items():
            for vid, (name, shards) in contents["ec"].items():
                if name == collection:
                    held.setdefault(vid, {})[server] = shards
        return held


def start_cluster(impl, directory):
    weed = binary("WEED_BINARY", "weed")
    volume_binary = binary("RUST_VOLUME_SERVER_BINARY", "weed-volume") if impl == "rust" else weed
    processes = {}
    with contextlib.ExitStack() as stack:
        def start(name, args):
            log = stack.enter_context((directory / f"{name}.log").open("a"))
            env = {k: v for k, v in os.environ.items() if not k.startswith(("AWS_", "WEED_"))}
            process = subprocess.Popen(args, cwd=directory, stdout=log, stderr=log, env=env)
            processes[name] = process
            stack.callback(stop, process)
            return process

        master, master_grpc, filer, filer_grpc, s3, s3_grpc, iceberg, *volume_ports = free_ports(7 + 2 * VOLUME_SERVERS)
        master_addr = f"127.0.0.1:{master}.{master_grpc}"
        filer_addr = f"127.0.0.1:{filer}.{filer_grpc}"
        (directory / "master").mkdir()
        start("master", [weed, "master", "-ip=127.0.0.1", "-ip.bind=127.0.0.1", f"-port={master}",
                         f"-port.grpc={master_grpc}", f"-mdir={directory / 'master'}", "-peers=none",
                         "-volumeSizeLimitMB=32", "-defaultReplication=000"])
        wait_for(lambda: http_json(f"http://127.0.0.1:{master}/cluster/status").get("IsLeader"), processes,
                 "master not ready")
        volumes = {}
        for i in range(VOLUME_SERVERS):
            port, grpc = volume_ports[2 * i], volume_ports[2 * i + 1]
            data = directory / f"volume{i}"
            data.mkdir()
            options = {"master": master_addr, "ip": "127.0.0.1", "ip.bind": "127.0.0.1", "port": port,
                       "port.grpc": grpc, "dir": data, "max": 40, "preStopSeconds": 0, "rack": f"rack{i}"}
            # Moves and EC copies between servers on loopback need the endpoint guard relaxed.
            if impl == "rust":
                args = [volume_binary, "--volume.allowUntrustedRemoteEndpoints"] + [f"--{k}={v}" for k, v in options.items()]
            else:
                args = [weed, "volume", "-volume.allowUntrustedRemoteEndpoints"] + [f"-{k}={v}" for k, v in options.items()]
            start(f"volume{i}", args)
            volumes[f"127.0.0.1:{port}"] = f"127.0.0.1:{port}.{grpc}"

        def registered():
            topology = http_json(f"http://127.0.0.1:{master}/dir/status")["Topology"]
            nodes = [n for dc in topology.get("DataCenters") or [] for rack in dc.get("Racks") or []
                     for n in rack.get("DataNodes") or []]
            return len(nodes) == VOLUME_SERVERS
        wait_for(registered, processes, "volume servers did not register")

        (directory / "filer").mkdir()
        start("filer", [weed, "filer", f"-master={master_addr}", "-ip=127.0.0.1", "-ip.bind=127.0.0.1",
                        f"-port={filer}", f"-port.grpc={filer_grpc}", f"-defaultStoreDir={directory / 'filer'}"])
        wait_for(lambda: listening(filer_grpc), processes, "filer not ready")
        start("s3", [weed, "s3", f"-filer={filer_addr}", f"-config={HERE / 's3.json'}", "-ip=127.0.0.1",
                     "-ip.bind=127.0.0.1", f"-port={s3}", f"-port.grpc={s3_grpc}",
                     f"-port.iceberg={iceberg}", "-port.lance=0"])
        wait_for(lambda: listening(s3) and listening(iceberg), processes, "s3 gateway not ready")
        wait_for(lambda: http_ready(f"http://127.0.0.1:{iceberg}/v1/config"), processes, "iceberg catalog not ready")
        yield Cluster(impl, directory, weed, master_addr, filer_addr, f"http://127.0.0.1:{filer}", s3, iceberg,
                      volumes, processes)


@pytest.fixture(scope="session", params=volume_impls())
def cluster(request, tmp_path_factory):
    directory = tmp_path_factory.mktemp(f"rowingest-{request.param}")
    print(f"\nRow ingestion cluster logs: {directory}")
    yield from start_cluster(request.param, directory)


@pytest.fixture(scope="session")
def tables(cluster):
    return cluster.client("s3tables")


@pytest.fixture(scope="session")
def s3(cluster):
    return cluster.client("s3")


def unique(prefix):
    return f"{prefix}-{uuid.uuid4().hex[:10]}"


@pytest.fixture
def table(tables, catalog):
    """A table bucket and namespace made with boto3 holding an Iceberg v2 table events,
    created through the REST catalog so its metadata carries the schema."""
    from pyiceberg.schema import Schema
    from pyiceberg.types import LongType, NestedField, StringType

    bucket = unique("rows")
    bucket_arn = tables.create_table_bucket(name=bucket)["arn"]
    tables.create_namespace(tableBucketARN=bucket_arn, namespace=["ns"])
    catalog(bucket).create_table(("ns", "events"), Schema(
        NestedField(1, "id", LongType(), required=True),
        NestedField(2, "label", StringType(), required=False),
    ), properties={"format-version": "2"})
    arn = tables.get_table(tableBucketARN=bucket_arn, namespace="ns", name="events")["tableARN"]
    yield {"bucket": bucket, "bucket_arn": bucket_arn, "arn": arn, "namespace": "ns", "name": "events"}
    drop_bucket(tables, bucket_arn)


def drop_bucket(tables, bucket_arn):
    with contextlib.suppress(Exception):
        for page in tables.get_paginator("list_tables").paginate(tableBucketARN=bucket_arn):
            for t in page["tables"]:
                tables.delete_table(tableBucketARN=bucket_arn, namespace=t["namespace"][0], name=t["name"])
    with contextlib.suppress(Exception):
        for page in tables.get_paginator("list_namespaces").paginate(tableBucketARN=bucket_arn):
            for ns in page["namespaces"]:
                tables.delete_namespace(tableBucketARN=bucket_arn, namespace=ns["namespace"][0])
    with contextlib.suppress(Exception):
        tables.delete_table_bucket(tableBucketARN=bucket_arn)


@pytest.fixture(scope="session")
def catalog(cluster):
    """A pyiceberg REST catalog on the gateway; it writes ordinary Iceberg data."""
    from pyiceberg.catalog.rest import RestCatalog

    def load(bucket):
        return RestCatalog(bucket, **{
            "uri": cluster.iceberg, "warehouse": f"s3://{bucket}", "prefix": bucket,
            "credential": f"admin:{CREDENTIALS['admin']}",
            "oauth2-server-uri": f"{cluster.iceberg}/v1/oauth/tokens",
            "s3.endpoint": cluster.endpoint, "s3.access-key-id": "admin",
            "s3.secret-access-key": CREDENTIALS["admin"], "s3.region": REGION,
            "s3.path-style-access": "true",
        })
    return load


def duckdb_connection(cluster):
    """A DuckDB connection with the iceberg extension and the gateway's S3 credentials.
    With DUCKDB_EXTENSION_DIRECTORY the extensions must be installed there already
    (make duckdb-extensions), so the read needs no network; otherwise DuckDB installs them."""
    import duckdb
    con = duckdb.connect()
    directory = os.environ.get("DUCKDB_EXTENSION_DIRECTORY")
    if directory:
        con.execute(f"SET extension_directory = '{directory}'")
        con.execute("SET autoinstall_known_extensions = false")
    for extension in ("httpfs", "avro", "iceberg"):
        if not directory:
            con.execute(f"INSTALL {extension}")
        con.execute(f"LOAD {extension}")
    host = cluster.endpoint.removeprefix("http://")
    con.execute(f"""CREATE SECRET gateway (TYPE S3, KEY_ID 'admin', SECRET '{CREDENTIALS["admin"]}',
                    ENDPOINT '{host}', URL_STYLE 'path', USE_SSL false, REGION '{REGION}')""")
    return con


@pytest.fixture(scope="session")
def read_table(cluster, catalog):
    """Reads a table's current snapshot with DuckDB. Only the metadata location comes from
    the REST catalog; DuckDB reads the metadata, manifests and data files through S3."""
    def read(table, columns="*", order_by="id"):
        location = catalog(table["bucket"]).load_table((table["namespace"], table["name"])).metadata_location
        con = duckdb_connection(cluster)
        try:
            return con.execute(f"SELECT {columns} FROM iceberg_scan('{location}') ORDER BY {order_by}").fetchall()
        finally:
            con.close()
    return read
