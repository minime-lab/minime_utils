"""Read a snapshot of key-value parameters from a MinIO JSON object."""

from collections.abc import Mapping
from types import MappingProxyType
from typing import Any

from botocore.exceptions import ClientError

from .client import build_s3_client
from .exceptions import MinIOObjectNotFoundError, MinIOReadError, MinIOWriteError
from .readers import read_json


def read_params(
    *, bucket: str, key: str, create_if_missing: bool = False
) -> Mapping[str, Any]:
    """Return a read-only mapping. Optionally initialise a missing file with {}."""
    try:
        values = read_json(bucket=bucket, key=key)
    except MinIOObjectNotFoundError:
        if not create_if_missing:
            raise
        try:
            build_s3_client().put_object(
                Bucket=bucket,
                Key=key,
                Body=b"{}",
                ContentType="application/json",
                IfNoneMatch="*",
            )
        except ClientError as exc:
            # Another process may have created the file since our first read.
            if exc.response["Error"]["Code"] != "PreconditionFailed":
                raise MinIOWriteError(f"Cannot initialise {bucket}/{key}") from exc
            values = read_json(bucket=bucket, key=key)
        else:
            values = {}

    if not isinstance(values, dict):
        raise MinIOReadError(f"Expected a JSON object in {bucket}/{key}")
    return MappingProxyType(values)
