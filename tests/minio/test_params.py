from unittest.mock import patch

import pytest
from botocore.exceptions import ClientError

from minime_utils.minio import MinIOObjectNotFoundError, MinIOReadError, read_params


@pytest.fixture
def client():
    with patch("minime_utils.minio.params.build_s3_client") as build:
        yield build.return_value


@patch("minime_utils.minio.params.read_json", return_value={"count": 3, "debug": False})
def test_read_params(read, client):
    params = read_params(bucket="example", key="settings.json", create_if_missing=True)
    read.assert_called_once_with(bucket="example", key="settings.json")
    assert params["count"] == 3
    assert params["debug"] is False
    assert params.get("missing", 1) == 1
    with pytest.raises(TypeError):
        params["count"] = 4
    client.put_object.assert_not_called()


@patch("minime_utils.minio.params.read_json", side_effect=MinIOObjectNotFoundError)
def test_missing_params(read, client):
    with pytest.raises(MinIOObjectNotFoundError):
        read_params(bucket="example", key="params.json")
    client.put_object.assert_not_called()
    assert (
        read_params(bucket="example", key="params.json", create_if_missing=True) == {}
    )
    client.put_object.assert_called_once_with(
        Bucket="example",
        Key="params.json",
        Body=b"{}",
        ContentType="application/json",
        IfNoneMatch="*",
    )


@patch(
    "minime_utils.minio.params.read_json",
    side_effect=[MinIOObjectNotFoundError, {"k": 1}],
)
def test_concurrent_creation(read, client):
    client.put_object.side_effect = ClientError(
        {"Error": {"Code": "PreconditionFailed"}}, "PutObject"
    )
    assert read_params(bucket="example", key="params.json", create_if_missing=True) == {
        "k": 1
    }


@patch("minime_utils.minio.params.read_json", side_effect=[[], MinIOReadError])
def test_invalid_or_unreadable_params_are_never_replaced(read, client):
    for _ in range(2):
        with pytest.raises(MinIOReadError):
            read_params(bucket="example", key="params.json", create_if_missing=True)
    client.put_object.assert_not_called()
