"""Dagster resources: S3 (MinIO) client and Spark session."""

from __future__ import annotations

import json

import boto3
from botocore.client import Config as BotoConfig
from botocore.exceptions import ClientError
from dagster import ConfigurableResource, InitResourceContext
from pydantic import PrivateAttr
from pyspark.sql import SparkSession

from taxi_pipeline import settings


class S3Resource(ConfigurableResource):
    """Thin boto3 wrapper around the MinIO object store."""

    endpoint_url: str
    access_key: str
    secret_key: str

    def client(self):
        # One boto3 Session per client: sessions are not thread-safe and bronze downloads
        # several months in parallel threads.
        return boto3.session.Session().client(
            "s3",
            endpoint_url=self.endpoint_url,
            aws_access_key_id=self.access_key,
            aws_secret_access_key=self.secret_key,
            region_name="us-east-1",
            config=BotoConfig(signature_version="s3v4", s3={"addressing_style": "path"}),
        )

    def put_bytes(self, bucket: str, key: str, data: bytes, content_type: str = "text/csv") -> None:
        self.client().put_object(Bucket=bucket, Key=key, Body=data, ContentType=content_type)

    def get_bytes(self, bucket: str, key: str) -> bytes:
        return self.client().get_object(Bucket=bucket, Key=key)["Body"].read()

    def list_keys(self, bucket: str, prefix: str) -> list[str]:
        paginator = self.client().get_paginator("list_objects_v2")
        return [
            obj["Key"] for page in paginator.paginate(Bucket=bucket, Prefix=prefix) for obj in page.get("Contents", [])
        ]

    def read_json(self, bucket: str, key: str) -> dict | None:
        """Content of a JSON object, or None if it does not exist."""
        try:
            body = self.client().get_object(Bucket=bucket, Key=key)["Body"].read()
        except ClientError as exc:
            if exc.response["Error"]["Code"] in ("NoSuchKey", "404"):
                return None
            raise
        return json.loads(body)

    def delete_prefix(self, bucket: str, prefix: str) -> int:
        client = self.client()
        deleted = 0
        for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
            keys = [{"Key": obj["Key"]} for obj in page.get("Contents", [])]
            if keys:
                client.delete_objects(Bucket=bucket, Delete={"Objects": keys})
                deleted += len(keys)
        return deleted


class SparkResource(ConfigurableResource):
    """Local-mode Spark session with Delta Lake, reading/writing MinIO through S3A.

    A single session is shared by every asset of a run (the job uses the
    in-process executor) and stopped when the run ends.
    """

    s3_endpoint: str
    s3_access_key: str
    s3_secret_key: str
    master: str = settings.SPARK_MASTER
    driver_memory: str = settings.SPARK_DRIVER_MEMORY
    shuffle_partitions: int = settings.SPARK_SHUFFLE_PARTITIONS

    _session: SparkSession | None = PrivateAttr(default=None)

    def get_session(self) -> SparkSession:
        if self._session is None:
            self._session = (
                SparkSession.builder.appName("taxi-pipeline")
                .master(self.master)
                .config("spark.driver.memory", self.driver_memory)
                .config("spark.sql.shuffle.partitions", str(self.shuffle_partitions))
                .config("spark.sql.session.timeZone", "UTC")
                .config("spark.ui.showConsoleProgress", "false")
                # Delta Lake (jars shipped in the image, see docker/dagster/Dockerfile)
                .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                # Bronze folders are month=YYYY-MM: keep the partition value as a string.
                .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
                .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
                .config("spark.hadoop.fs.s3a.endpoint", self.s3_endpoint)
                .config("spark.hadoop.fs.s3a.access.key", self.s3_access_key)
                .config("spark.hadoop.fs.s3a.secret.key", self.s3_secret_key)
                .config("spark.hadoop.fs.s3a.path.style.access", "true")
                .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(self.s3_endpoint.startswith("https")).lower())
                .config(
                    "spark.hadoop.fs.s3a.aws.credentials.provider",
                    "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
                )
                .config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
                .getOrCreate()
            )
            self._session.sparkContext.setLogLevel("WARN")
        return self._session

    def teardown_after_execution(self, context: InitResourceContext) -> None:
        if self._session is not None:
            self._session.stop()
            self._session = None
