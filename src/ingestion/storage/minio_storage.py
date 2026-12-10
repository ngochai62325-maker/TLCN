"""Client làm việc với MinIO (S3-compatible object storage)."""

import json
import os
from typing import List, Optional

import boto3
from botocore.exceptions import ClientError


class MinioStorage:
    DEFAULT_BUCKET = "warehouse"

    def __init__(
        self,
        endpoint: Optional[str] = None,
        access_key: Optional[str] = None,
        secret_key: Optional[str] = None,
        region: str = "us-east-1",
        secure: bool = False,
        default_bucket: str = DEFAULT_BUCKET,
    ):
        self.endpoint = endpoint or os.environ.get("MINIO_ENDPOINT", "localhost:9000")
        self.access_key = access_key or os.environ.get("MINIO_ROOT_USER", "admin")
        self.secret_key = secret_key or os.environ.get("MINIO_ROOT_PASSWORD", "password123")
        self.region = region
        self.default_bucket = default_bucket

        protocol = "https" if secure else "http"
        self.s3_client = boto3.client(
            "s3",
            endpoint_url=f"{protocol}://{self.endpoint}",
            aws_access_key_id=self.access_key,
            aws_secret_access_key=self.secret_key,
            region_name=self.region,
        )

    def _bucket(self, bucket: Optional[str]) -> str:
        return self.default_bucket if not bucket or bucket == "bronze" else bucket

    def ensure_bucket(self, bucket: str = DEFAULT_BUCKET) -> None:
        target = self._bucket(bucket)
        try:
            self.s3_client.head_bucket(Bucket=target)
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "404":
                self.s3_client.create_bucket(Bucket=target)
            else:
                raise

    def upload_file(self, local_path: str, bucket: str = DEFAULT_BUCKET, key: str = "") -> str:
        target = self._bucket(bucket)
        self.ensure_bucket(target)
        self.s3_client.upload_file(local_path, target, key)
        return f"s3://{target}/{key}"

    def upload_bytes(self, data: bytes, bucket: str = DEFAULT_BUCKET, key: str = "") -> str:
        target = self._bucket(bucket)
        self.ensure_bucket(target)
        self.s3_client.put_object(Bucket=target, Key=key, Body=data)
        return f"s3://{target}/{key}"

    def upload_json(self, data: dict, bucket: str = DEFAULT_BUCKET, key: str = "") -> str:
        target = self._bucket(bucket)
        self.ensure_bucket(target)
        self.s3_client.put_object(
            Bucket=target,
            Key=key,
            Body=json.dumps(data).encode("utf-8"),
            ContentType="application/json",
        )
        return f"s3://{target}/{key}"

    def download_file(self, bucket: str, key: str, local_path: str) -> str:
        self.s3_client.download_file(self._bucket(bucket), key, local_path)
        return local_path

    def file_exists(self, bucket: str, key: str) -> bool:
        try:
            self.s3_client.head_object(Bucket=self._bucket(bucket), Key=key)
            return True
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "404":
                return False
            raise

    def list_objects(self, bucket: str, prefix: str) -> List[dict]:
        paginator = self.s3_client.get_paginator("list_objects_v2")
        items: List[dict] = []
        for page in paginator.paginate(Bucket=self._bucket(bucket), Prefix=prefix):
            items.extend(page.get("Contents", []))
        return items
