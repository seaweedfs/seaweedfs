"""PutRows and GetChannel through an unmodified boto3 client.

Usage: rows_boto3.py ENDPOINT REGION ACCESS_KEY SECRET_KEY TABLE_ARN
Prints one JSON object with the two responses.
"""
import json
import sys

import boto3

endpoint, region, access_key, secret_key, table_arn = sys.argv[1:6]
client = boto3.client(
    "s3tables",
    endpoint_url=endpoint,
    region_name=region,
    aws_access_key_id=access_key,
    aws_secret_access_key=secret_key,
)
put = client.put_rows(
    tableARN=table_arn,
    payload=b'{"id":101,"name":"boto3"}\n{"id":102}\n',
    payloadFormat="JSON",
)
channel = client.get_channel(tableARN=table_arn)
print(json.dumps({
    "acceptedRows": put["acceptedRows"],
    "state": channel["state"],
    "buffered": channel["approximateNumberOfBufferedRows"],
}))
