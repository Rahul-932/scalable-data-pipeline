"""
ingestion/s3_uploader.py

Uploads ingested data to the data lake (S3 / MinIO) as partitioned Parquet files.
Supports Bronze / Silver / Gold zone conventions.
"""

import io
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import ClientError

logger = logging.getLogger(__name__)

Zone = Literal["bronze", "silver", "gold"]


class DataLakeUploader:
    """
    Writes DataFrames to the data lake in a partitioned Parquet layout:

        s3://<bucket>/<zone>/<dataset>/<year>/<month>/<day>/<filename>.parquet
    """

    def __init__(
        self,
        endpoint_url: str,
        aws_access_key: str,
        aws_secret_key: str,
        bucket: str,
        region: str = "us-east-1",
    ):
        self.bucket = bucket
        self.client = boto3.client(
            "s3",
            endpoint_url=endpoint_url,
            aws_access_key_id=aws_access_key,
            aws_secret_access_key=aws_secret_key,
            region_name=region,
        )
        self._ensure_bucket()

    def _ensure_bucket(self):
        try:
            self.client.head_bucket(Bucket=self.bucket)
        except ClientError:
            self.client.create_bucket(Bucket=self.bucket)
            logger.info("Created bucket: %s", self.bucket)

    def _build_s3_key(self, zone: Zone, dataset: str, run_id: str) -> str:
        now = datetime.now(timezone.utc)
        return (
            f"{zone}/{dataset}/"
            f"year={now.year}/month={now.month:02d}/day={now.day:02d}/"
            f"{dataset}_{run_id}.parquet"
        )

    def upload_records(
        self,
        records: list[dict],
        zone: Zone,
        dataset: str,
        run_id: str | None = None,
        schema_overrides: dict | None = None,
    ) -> str:
        """
        Convert a list of dicts to Parquet and upload to the data lake.

        Args:
            records: List of record dicts.
            zone: Data lake zone (bronze / silver / gold).
            dataset: Logical dataset name (e.g. "orders", "users").
            run_id: Unique run identifier (defaults to timestamp).
            schema_overrides: Optional column dtype overrides.

        Returns:
            The full S3 URI of the uploaded file.
        """
        if not records:
            logger.warning("No records to upload for dataset=%s", dataset)
            return ""

        run_id = run_id or datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
        df = pd.DataFrame(records)

        if schema_overrides:
            for col, dtype in schema_overrides.items():
                if col in df.columns:
                    df[col] = df[col].astype(dtype)

        # Add pipeline metadata columns
        df["_zone"] = zone
        df["_dataset"] = dataset
        df["_run_id"] = run_id
        df["_uploaded_at"] = datetime.now(timezone.utc).isoformat()

        buffer = io.BytesIO()
        table = pa.Table.from_pandas(df, preserve_index=False)
        pq.write_table(table, buffer, compression="snappy")
        buffer.seek(0)

        key = self._build_s3_key(zone, dataset, run_id)
        self.client.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=buffer.getvalue(),
            ContentType="application/octet-stream",
        )

        s3_uri = f"s3://{self.bucket}/{key}"
        logger.info(
            "Uploaded %d records to %s (%s)",
            len(records), s3_uri, zone.upper()
        )
        return s3_uri

    def list_partitions(self, zone: Zone, dataset: str) -> list[str]:
        """List all Parquet files for a dataset in a zone."""
        prefix = f"{zone}/{dataset}/"
        paginator = self.client.get_paginator("list_objects_v2")
        keys = []
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                keys.append(obj["Key"])
        return keys

    def read_dataset(self, zone: Zone, dataset: str) -> pd.DataFrame:
        """Read an entire dataset from the data lake into a DataFrame."""
        keys = self.list_partitions(zone, dataset)
        if not keys:
            return pd.DataFrame()

        frames = []
        for key in keys:
            response = self.client.get_object(Bucket=self.bucket, Key=key)
            buf = io.BytesIO(response["Body"].read())
            frames.append(pq.read_table(buf).to_pandas())

        df = pd.concat(frames, ignore_index=True)
        logger.info("Read %d rows from %s/%s", len(df), zone, dataset)
        return df
