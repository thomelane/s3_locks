import pytest
from botocore.exceptions import ClientError


def test_no_such_key_error(s3_object, s3_client):
    with pytest.raises(ClientError) as excinfo:
        s3_client.get_object(
            Bucket=s3_object["bucket"], Key="definitely-not-present-key"
        )
    err = excinfo.value.response["Error"]
    assert err["Code"] == "NoSuchKey"


def test_if_none_match(s3_object, s3_client):
    s3_client.put_object(Bucket=s3_object["bucket"], Key=s3_object["key"], Body=b"{}")
    with pytest.raises(ClientError) as excinfo:
        s3_client.put_object(
            Bucket=s3_object["bucket"],
            Key=s3_object["key"],
            Body=b"{}",
            IfNoneMatch="*",
        )
    err = excinfo.value.response["Error"]
    assert err["Code"] == "PreconditionFailed"


def test_if_match_on_changed(s3_object, s3_client):
    response = s3_client.put_object(
        Bucket=s3_object["bucket"], Key=s3_object["key"], Body=b"something"
    )
    etag = response["ETag"]
    s3_client.put_object(
        Bucket=s3_object["bucket"], Key=s3_object["key"], Body=b"different"
    )  # etag above is no longer valid
    with pytest.raises(ClientError) as excinfo:
        s3_client.put_object(
            Bucket=s3_object["bucket"],
            Key=s3_object["key"],
            Body=b"different",
            IfMatch=etag,
        )
    err = excinfo.value.response["Error"]
    assert err["Code"] == "PreconditionFailed"


def test_if_match_on_deleted(s3_object, s3_client):
    response = s3_client.put_object(
        Bucket=s3_object["bucket"], Key=s3_object["key"], Body=b"something"
    )
    etag = response["ETag"]
    s3_client.delete_object(
        Bucket=s3_object["bucket"], Key=s3_object["key"]
    )  # etag above is no longer valid
    with pytest.raises(ClientError) as excinfo:
        s3_client.put_object(
            Bucket=s3_object["bucket"],
            Key=s3_object["key"],
            Body=b"different",
            IfMatch=etag,
        )
    err = excinfo.value.response["Error"]
    assert err["Code"] == "NoSuchKey"
