#!/usr/bin/env python3
"""Drive the SeaweedFS Lance Namespace with Spark.

Spark reaches the catalog through the Lance Spark connector's DSV2 catalog,
`org.lance.spark.LanceNamespaceSparkCatalog` with `impl=rest`, which speaks the
same routes this catalog implements. It is the Lance counterpart of the Spark
Iceberg suite next door.

Every step prints what happened. The last line is PASS, or a line starting with
FAIL that names the step, so the Go harness can report something useful rather
than a stack trace.
"""

import argparse
import sys

from pyspark.sql import SparkSession
from pyspark.sql.types import ArrayType, FloatType


def check(condition, message):
    if not condition:
        print(f"FAIL: {message}", file=sys.stderr)
        raise SystemExit(1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--namespace-url", required=True)
    parser.add_argument("--s3-endpoint", required=True)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--namespace", default="ml")
    parser.add_argument("--table", default="embeddings")
    parser.add_argument("--access-key", default="any")
    parser.add_argument("--secret-key", default="any")
    parser.add_argument("--packages", required=True)
    parser.add_argument("--ivy-dir", default="/tmp/ivy")
    args = parser.parse_args()

    # storage.* is handed to lance as its object_store options, so these are
    # object_store's own key names rather than Spark's s3a ones.
    spark = (
        SparkSession.builder.appName("SeaweedFS Lance Namespace Test")
        .config("spark.jars.ivy", args.ivy_dir)
        .config("spark.jars.packages", args.packages)
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
        .config("spark.sql.catalog.lance.impl", "rest")
        .config("spark.sql.catalog.lance.uri", args.namespace_url)
        .config(
            "spark.sql.catalog.lance.headers.x-api-key",
            f"{args.access_key}:{args.secret_key}",
        )
        .config("spark.sql.catalog.lance.storage.aws_endpoint", args.s3_endpoint)
        .config("spark.sql.catalog.lance.storage.allow_http", "true")
        .config("spark.sql.catalog.lance.storage.aws_access_key_id", args.access_key)
        .config("spark.sql.catalog.lance.storage.aws_secret_access_key", args.secret_key)
        .config("spark.sql.catalog.lance.storage.aws_region", "us-east-1")
        .config("spark.sql.catalog.lance.storage.virtual_hosted_style_request", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    print(f"spark {spark.version} connected to {args.namespace_url}")

    ns = f"lance.`{args.bucket}`.{args.namespace}"
    table = f"{ns}.{args.table}"

    # 1. A table bucket is the first level of the namespace path, so the
    #    namespace below it is created through the catalog like any other.
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {ns}")
    namespaces = [row[0] for row in spark.sql(f"SHOW NAMESPACES IN lance.`{args.bucket}`").collect()]
    print(f"SHOW NAMESPACES -> {namespaces}")
    check(
        any(args.namespace in name for name in namespaces),
        f"{args.namespace} is not listed in {namespaces}",
    )

    # 2. Creating a table. The connector declares it through the namespace and
    #    writes the data itself, which is the split this catalog serves.
    spark.sql(f"DROP TABLE IF EXISTS {table}")
    spark.sql(
        f"CREATE TABLE {table} (id BIGINT, title STRING, vector ARRAY<FLOAT>) USING lance"
    )
    # SHOW TABLES gives back the namespace's own identifiers - bucket, namespace
    # and name joined by the delimiter - rather than a bare Spark table name.
    tables = [row[1] for row in spark.sql(f"SHOW TABLES IN {ns}").collect()]
    print(f"SHOW TABLES -> {tables}")
    check(
        any(args.table in name for name in tables),
        f"{args.table} is not listed in {tables}",
    )

    # 3. Write, and read back through the catalog.
    spark.sql(
        f"""INSERT INTO {table} VALUES
        (1, 'one',   array(1.0f, 2.0f, 3.0f)),
        (2, 'two',   array(2.0f, 3.0f, 4.0f)),
        (3, 'three', array(3.0f, 4.0f, 5.0f))"""
    )
    count = spark.sql(f"SELECT count(*) FROM {table}").collect()[0][0]
    print(f"count -> {count}")
    check(count == 3, f"read back {count} rows, want 3")

    # 4. The schema survived the round trip, vector column included - the type
    #    as well as the name, since a column that came back as ARRAY<DOUBLE> or
    #    ARRAY<STRING> would still be called "vector".
    fields = {field.name: field.dataType for field in spark.table(table).schema.fields}
    print(f"schema -> {[(n, t.simpleString()) for n, t in sorted(fields.items())]}")
    check({"id", "title", "vector"} <= set(fields), f"schema lost columns: {sorted(fields)}")
    vector = fields["vector"]
    check(
        isinstance(vector, ArrayType) and isinstance(vector.elementType, FloatType),
        f"vector came back as {vector.simpleString()}, want array<float>",
    )
    check(
        fields["id"].simpleString() == "bigint",
        f"id came back as {fields['id'].simpleString()}, want bigint",
    )

    # 5. A filter, so it is not only a full scan.
    rows = spark.sql(f"SELECT id, title FROM {table} WHERE id >= 2 ORDER BY id").collect()
    print(f"filtered -> {[(r[0], r[1]) for r in rows]}")
    check(len(rows) == 2, f"filter returned {len(rows)} rows, want 2")
    check(rows[0][0] == 2, f"filter returned {rows[0][0]} first, want 2")

    # 6. Appending again, because a second commit is the one that fails when a
    #    store cannot order commits - this store can, so it must not.
    spark.sql(f"INSERT INTO {table} VALUES (4, 'four', array(4.0f, 5.0f, 6.0f))")
    count = spark.sql(f"SELECT count(*) FROM {table}").collect()[0][0]
    print(f"count after a second commit -> {count}")
    check(count == 4, f"after appending, {count} rows, want 4")

    # 7. And the dataset is readable straight off its location, with no catalog
    #    in the path. This is the property that lets duckdb, pandas and
    #    DataFusion read these tables, so it is read rather than asserted by
    #    comment: the reader is given the storage options directly and never
    #    consults spark.sql.catalog.lance.
    location = f"s3://{args.bucket}/{args.namespace}/{args.table}"
    direct = (
        spark.read.format("lance")
        .option("aws_endpoint", args.s3_endpoint)
        .option("allow_http", "true")
        .option("aws_access_key_id", args.access_key)
        .option("aws_secret_access_key", args.secret_key)
        .option("aws_region", "us-east-1")
        .load(location)
    )
    direct_count = direct.count()
    print(f"direct read of {location} -> {direct_count} rows")
    check(direct_count == 4, f"direct read got {direct_count} rows, want 4")

    # 8. Rename. The connector sends the spec's new_table_name, and
    #    new_namespace_id when the table moves. The new name is written
    #    unqualified, or from the bucket: with the catalog's own name in front,
    #    the connector forwards that name as part of the namespace.
    renamed = f"{ns}.{args.table}_renamed"
    spark.sql(f"ALTER TABLE {table} RENAME TO {args.table}_renamed")
    tables = [row[1] for row in spark.sql(f"SHOW TABLES IN {ns}").collect()]
    print(f"SHOW TABLES after rename -> {tables}")
    check(any(name.endswith(f"{args.table}_renamed") for name in tables), f"the new name is not listed: {tables}")
    check(not any(name.endswith(f"${args.table}") for name in tables), f"the old name is still listed: {tables}")

    count = spark.sql(f"SELECT count(*) FROM {renamed}").collect()[0][0]
    check(count == 4, f"the renamed table reads {count} rows, want 4")
    rows = spark.sql(f"SELECT id FROM {renamed} WHERE id >= 2 ORDER BY id").collect()
    check([r[0] for r in rows] == [2, 3, 4], f"a filter on the renamed table returned {rows}")
    vector = spark.table(renamed).schema["vector"].dataType
    check(
        isinstance(vector, ArrayType) and isinstance(vector.elementType, FloatType),
        f"the renamed table's vector reads as {vector.simpleString()}",
    )

    spark.sql(f"INSERT INTO {renamed} VALUES (5, 'five', array(5.0f, 6.0f, 7.0f))")
    count = spark.sql(f"SELECT count(*) FROM {renamed}").collect()[0][0]
    check(count == 5, f"after writing to the renamed table, {count} rows, want 5")

    # Named after the source, so it is another namespace whatever --namespace is.
    archive_ns = f"{args.namespace}_archive"
    archive = f"lance.`{args.bucket}`.{archive_ns}"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {archive}")
    spark.sql(f"ALTER TABLE {renamed} RENAME TO `{args.bucket}`.{archive_ns}.{args.table}_moved")
    count = spark.sql(f"SELECT count(*) FROM {archive}.{args.table}_moved").collect()[0][0]
    check(count == 5, f"the table moved to another namespace reads {count} rows, want 5")
    left = [row[1] for row in spark.sql(f"SHOW TABLES IN {ns}").collect()]
    # SHOW TABLES gives the namespace's identifiers; the table name is the last part.
    check(
        f"{args.table}_renamed" not in [name.split("$")[-1] for name in left],
        f"the moved table is still listed in {ns}: {left}",
    )

    # Only the catalog entry moved: the dataset is where it was written.
    moved_count = (
        spark.read.format("lance")
        .option("aws_endpoint", args.s3_endpoint)
        .option("allow_http", "true")
        .option("aws_access_key_id", args.access_key)
        .option("aws_secret_access_key", args.secret_key)
        .option("aws_region", "us-east-1")
        .load(location)
        .count()
    )
    print(f"after both renames, direct read of {location} -> {moved_count} rows")
    check(moved_count == 5, f"direct read after the renames got {moved_count} rows, want 5")

    spark.stop()
    print("PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
