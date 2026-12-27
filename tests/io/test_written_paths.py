from __future__ import annotations

import boto3
import pytest

import daft
from daft.context import execution_config_ctx


@pytest.mark.parametrize("write_mode", ["append", "overwrite"])
@pytest.mark.parametrize(
    ("file_format", "native_parquet_writer"),
    [("parquet", True), ("parquet", False), ("csv", True), ("json", True)],
)
def test_paths_returned_by_a_write_to_s3_can_be_read(
    aws_server, aws_credentials, reset_aws, file_format, native_parquet_writer, write_mode
):
    key_id = aws_credentials["AWS_ACCESS_KEY_ID"]
    secret = aws_credentials["AWS_SECRET_ACCESS_KEY"]
    boto3.client(
        "s3", endpoint_url=aws_server, region_name="us-east-1", aws_access_key_id=key_id, aws_secret_access_key=secret
    ).create_bucket(Bucket="written-paths")
    io_config = daft.io.IOConfig(
        s3=daft.io.S3Config(
            endpoint_url=aws_server, region_name="us-east-1", key_id=key_id, access_key=secret, use_ssl=False
        )
    )

    df = daft.from_pydict({"x": [1, 2, 3]})
    with execution_config_ctx(native_parquet_writer=native_parquet_writer):
        write = getattr(df, f"write_{file_format}")
        paths = write("s3://written-paths/out", write_mode=write_mode, io_config=io_config).to_pydict()["path"]

    assert paths
    assert all(path.startswith("s3://written-paths/out/") for path in paths), paths
    read = getattr(daft, f"read_{file_format}")(paths, io_config=io_config)
    assert sorted(read.to_pydict()["x"]) == [1, 2, 3]
