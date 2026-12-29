"""ObjectStore — the single boto3/MinIO surface and the CAS primitives.

Every conditional write in the engine goes through ``put_if_absent`` (guards a
fresh key with ``If-None-Match: *``) and ``put_if_match`` (swaps an existing key
with ``If-Match: <etag>``). These are exactly the primitives validated in the
Phase 0 spike.
"""

from __future__ import annotations

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from .config import EngineConfig
from .errors import CommitConflict, NotFound

_PRECONDITION_FAILED = 412
_NOT_FOUND = 404


class ObjectStore:
    def __init__(self, config: EngineConfig):
        self._config = config
        self._bucket = config.bucket
        self._client = boto3.session.Session().client(
            "s3",
            endpoint_url=config.endpoint_url,
            aws_access_key_id=config.access_key,
            aws_secret_access_key=config.secret_key,
            region_name=config.region,
            # We drive commit retries ourselves; do not let botocore silently
            # retry a conditional write underneath us. ``total_max_attempts`` counts
            # the first try; ``max_attempts: 1`` meant one retry (two sends).
            config=Config(signature_version="s3v4", retries={"total_max_attempts": 1}),
        )

    # -- bucket -------------------------------------------------------------
    def ensure_bucket(self) -> None:
        try:
            self._client.create_bucket(Bucket=self._bucket)
        except ClientError as e:
            code = e.response["Error"]["Code"]
            if code not in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
                raise

    # -- writes -------------------------------------------------------------
    def put_if_absent(self, key: str, body: bytes) -> str:
        """PUT only if the key does not exist (``If-None-Match: *``).

        Raises CommitConflict (412) if the key already exists.
        """
        try:
            resp = self._client.put_object(
                Bucket=self._bucket, Key=key, Body=body, IfNoneMatch="*"
            )
            return resp["ETag"]
        except ClientError as e:
            self._raise_for_precondition(e, key)
            raise

    def put_if_match(self, key: str, body: bytes, etag: str) -> str:
        """PUT only if the current object etag matches (``If-Match: <etag>``).

        Raises CommitConflict (412) if the etag no longer matches.
        """
        try:
            resp = self._client.put_object(
                Bucket=self._bucket, Key=key, Body=body, IfMatch=etag
            )
            return resp["ETag"]
        except ClientError as e:
            self._raise_for_precondition(e, key)
            raise

    # -- reads --------------------------------------------------------------
    def get(self, key: str) -> bytes:
        try:
            resp = self._client.get_object(Bucket=self._bucket, Key=key)
            return resp["Body"].read()
        except ClientError as e:
            if self._status(e) == _NOT_FOUND:
                raise NotFound(key) from e
            raise

    def get_range(self, key: str, offset: int, length: int) -> bytes:
        """GET ``length`` bytes starting at ``offset`` (HTTP ``Range``).

        Returns fewer bytes if the object ends inside the range; the caller checks.
        """
        try:
            resp = self._client.get_object(
                Bucket=self._bucket, Key=key, Range=f"bytes={offset}-{offset + length - 1}"
            )
            return resp["Body"].read()
        except ClientError as e:
            if self._status(e) == _NOT_FOUND:
                raise NotFound(key) from e
            raise

    def try_get_with_etag(self, key: str) -> tuple[bytes, str] | None:
        try:
            resp = self._client.get_object(Bucket=self._bucket, Key=key)
            return resp["Body"].read(), resp["ETag"]
        except ClientError as e:
            if self._status(e) == _NOT_FOUND:
                return None
            raise

    def delete(self, key: str) -> None:
        """Delete an object. Idempotent — deleting a missing key is a no-op.

        Used by compaction GC (ADR-0003) and WAL retirement, never on the
        correctness-critical commit path.
        """
        self._client.delete_object(Bucket=self._bucket, Key=key)

    def list_keys(self, prefix: str) -> list[str]:
        """List keys under a prefix. Also used by GC/WAL to enumerate objects."""
        keys: list[str] = []
        token: str | None = None
        while True:
            kwargs = {"Bucket": self._bucket, "Prefix": prefix}
            if token:
                kwargs["ContinuationToken"] = token
            resp = self._client.list_objects_v2(**kwargs)
            keys.extend(obj["Key"] for obj in resp.get("Contents", []))
            if not resp.get("IsTruncated"):
                break
            token = resp.get("NextContinuationToken")
        return keys

    # -- helpers ------------------------------------------------------------
    @staticmethod
    def _status(e: ClientError) -> int:
        return e.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)

    def _raise_for_precondition(self, e: ClientError, key: str) -> None:
        if self._status(e) == _PRECONDITION_FAILED:
            raise CommitConflict(key) from e
