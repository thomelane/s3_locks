from uuid import uuid4

import boto3
import pytest
from moto import mock_aws


@pytest.fixture
def s3_client():
    with mock_aws():
        yield boto3.client("s3", region_name="us-east-1")


@pytest.fixture
def s3_object(s3_client):
    bucket = "test-s3-locks-bucket"
    s3_client.create_bucket(Bucket=bucket)
    key = f"s3_locks/tests/{uuid4()}"
    data = {"bucket": bucket, "key": key, "lock_key": f"{key}.lock"}
    yield data
    # no cleanup needed since moto creates fresh mock environments for each test
