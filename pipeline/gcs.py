"""Cloud step 1: download a source straight into the data lake (GCS), never to local disk.

    gs://<bucket>/landing/<source>/<run_date>/<filename>      exact copy of the download
    gs://<bucket>/raw/flights/<run_date>/flights.ndjson        load-ready copy for BigQuery

Why in memory: the brief requires that the production ingestion path does not depend
on files stored locally before the upload. The sources are a few MB, so holding one
in memory is cheap.

Why the extra NDJSON file for flights: flights.json is ONE JSON object
{"headers": [...], "rows": [[...], ...]}, which BigQuery cannot load. BigQuery needs
newline-delimited JSON (one object per line), so we convert it here. airports.csv is
already load-ready, so BigQuery loads it directly from landing/.

Rerunning the same run date overwrites that date's objects, so reruns are safe.
"""
import hashlib
import json
import logging
import os

import requests

from pipeline.config import HTTP_TIMEOUT_S, SOURCES
from pipeline.load_raw import to_column_name
from pipeline.validate import read_header_and_count, validate_bytes

log = logging.getLogger(__name__)


def bucket_name() -> str:
    name = os.environ.get("GCS_BUCKET")
    if not name:
        raise RuntimeError("GCS_BUCKET is not set (see .env.example)")
    return name


def fetch(url: str) -> bytes:
    resp = requests.get(url, timeout=HTTP_TIMEOUT_S)
    resp.raise_for_status()  # HTTP errors fail the task -> Airflow retries it
    return resp.content


def json_table_to_ndjson(data: bytes) -> bytes:
    """{"headers": [...], "rows": [[...]]} -> one JSON object per line.

    Values become strings; missing AND empty values become null. That is what the
    Postgres raw load ends up with (COPY ... CSV reads an empty field as NULL), so the
    same staging SQL gives the same results in both warehouses.
    """
    table = json.loads(data)
    keys = [to_column_name(h) for h in table["headers"]]
    lines = (
        json.dumps(dict(zip(keys, (None if v is None or v == "" else str(v) for v in row))), ensure_ascii=False)
        for row in table["rows"]
    )
    return ("\n".join(lines) + "\n").encode("utf-8")


def upload(bucket, path: str, data: bytes, content_type: str) -> str:
    bucket.blob(path).upload_from_string(data, content_type=content_type)
    uri = f"gs://{bucket.name}/{path}"
    log.info("Uploaded %d bytes to %s", len(data), uri)
    return uri


def extract_to_gcs(source: str, run_date: str) -> dict:
    from google.cloud import storage  # imported here so the local pipeline never needs it

    cfg = SOURCES[source]
    bucket = storage.Client(project=os.environ.get("GCP_PROJECT_ID")).bucket(bucket_name())

    log.info("Downloading %s", cfg["url"])
    data = fetch(cfg["url"])
    sha256 = hashlib.sha256(data).hexdigest()

    landing_uri = upload(bucket, f"landing/{source}/{run_date}/{cfg['filename']}", data, "application/octet-stream")
    if cfg["format"] == "json_table":
        load_uri = upload(bucket, f"raw/{source}/{run_date}/{source}.ndjson",
                          json_table_to_ndjson(data), "application/x-ndjson")
    else:
        load_uri = landing_uri  # CSV is already load-ready

    header, _ = read_header_and_count(source, data)
    result = {
        "source": source, "uri": landing_uri, "load_uri": load_uri, "sha256": sha256, "bytes": len(data),
        "columns": [to_column_name(h) for h in header],  # BigQuery load schema (all STRING)
    }
    log.info("Extracted %s", result)
    return result


def read_object(uri: str) -> bytes:
    from google.cloud import storage

    client = storage.Client(project=os.environ.get("GCP_PROJECT_ID"))
    return storage.Blob.from_string(uri, client=client).download_as_bytes()


def validate_gcs(source: str, uri: str) -> dict:
    """Cloud step 2: the same checks as the local pipeline, on the landing object in GCS."""
    return validate_bytes(source, read_object(uri))


if __name__ == "__main__":  # manual use: python -m pipeline.gcs flights 2026-12-05
    import sys

    logging.basicConfig(level=logging.INFO)
    print(extract_to_gcs(sys.argv[1], sys.argv[2]))
