"""Step 2: check a downloaded file BEFORE it is allowed into the database.

A broken or truncated download must fail here, so it never replaces good data.
The checks work on the file's bytes, so the local pipeline (file on disk) and the
cloud pipeline (object in GCS, see pipeline/gcs.py) run exactly the same checks.
"""
import csv
import io
import json
import logging
from pathlib import Path

from pipeline.config import SOURCES

log = logging.getLogger(__name__)


class ValidationError(Exception):
    pass


def read_header_and_count(source: str, data: bytes) -> tuple[list[str], int]:
    fmt = SOURCES[source]["format"]
    if fmt == "json_table":
        table = json.loads(data)
        return list(table["headers"]), len(table["rows"])
    if fmt == "csv":
        reader = csv.reader(io.StringIO(data.decode("utf-8"), newline=""))
        header = next(reader)
        return header, sum(1 for _ in reader)
    raise ValueError(f"unknown format {fmt}")


def validate_bytes(source: str, data: bytes) -> dict:
    cfg = SOURCES[source]
    try:
        header, rows = read_header_and_count(source, data)
    except (json.JSONDecodeError, KeyError, StopIteration, UnicodeDecodeError) as e:
        raise ValidationError(f"{source}: file cannot be parsed: {e}") from e

    missing = [c for c in cfg["required_columns"] if c not in header]
    if missing:
        raise ValidationError(f"{source}: missing columns {missing}")
    if not cfg["min_rows"] <= rows <= cfg["max_rows"]:
        raise ValidationError(f"{source}: {rows} rows, expected {cfg['min_rows']}-{cfg['max_rows']}")

    log.info("%s OK: %d rows, %d columns", source, rows, len(header))
    return {"source": source, "rows": rows, "columns": len(header)}


def validate(source: str, path: str) -> dict:
    """Local pipeline: validate a file in the landing directory."""
    return validate_bytes(source, Path(path).read_bytes())
