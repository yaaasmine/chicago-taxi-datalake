"""Wait for MinIO and create the datalake buckets (run once by the `datalake-init` service)."""

import os
import time

import boto3
from botocore.client import Config
from botocore.exceptions import BotoCoreError, ClientError

from taxi_pipeline import settings


def main(retries: int = 60, delay: float = 2.0) -> None:
    client = boto3.client(
        "s3",
        endpoint_url=settings.S3_ENDPOINT,
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name="us-east-1",
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )
    for attempt in range(1, retries + 1):
        try:
            existing = {b["Name"] for b in client.list_buckets().get("Buckets", [])}
            break
        except (BotoCoreError, ClientError) as exc:
            print(f"[bootstrap] MinIO not ready ({attempt}/{retries}): {exc}")
            time.sleep(delay)
    else:
        raise SystemExit("[bootstrap] MinIO unreachable, giving up")

    for bucket in settings.DATALAKE_BUCKETS:
        if bucket not in existing:
            client.create_bucket(Bucket=bucket)
            print(f"[bootstrap] created bucket '{bucket}'")
        else:
            print(f"[bootstrap] bucket '{bucket}' already exists")


if __name__ == "__main__":
    main()
