import logging
from pathlib import Path

from google.cloud import bigquery
from google.oauth2 import service_account

import boto3

logger = logging.getLogger(__name__)

BUCKET = "1238279551-noaa-weather-data"
LANDING_PREFIX = "landing"
STAGING_PREFIX = "staging"

# project/
# ├── noaa/        <- this file
# └── data/
DATA_DIR = Path(__file__).resolve().parents[1] / "data"

s3_client = boto3.client("s3")
GCP_KEY_PATH = Path(__file__).resolve().parents[1] / "noaa-loader.json"

def bq_client() -> bigquery.Client:
    """BigQuery client from the service-account key if present, else default credentials (gcloud login)."""
    if GCP_KEY_PATH.exists():
        creds = service_account.Credentials.from_service_account_file(GCP_KEY_PATH)
        return bigquery.Client(credentials=creds, project=creds.project_id)
    return bigquery.Client()

def list_keys(prefix, suffix=".csv"):
    """Yield every object key under prefix ending with suffix."""
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(suffix):
                yield obj["Key"]

def upload_file(path, key):
    """Upload a local file to s3://BUCKET/key (raises on failure)."""
    s3_client.upload_file(str(path), BUCKET, key)
    logger.info("Uploaded %s -> s3://%s/%s", path, BUCKET, key)


def put_bytes(data, key):
    """Write in-memory bytes/str to s3://BUCKET/key (raises on failure)."""
    s3_client.put_object(Bucket=BUCKET, Key=key, Body=data)
    logger.info("Uploaded s3://%s/%s", BUCKET, key)