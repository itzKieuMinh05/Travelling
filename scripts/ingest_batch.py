"""Idempotently publish complete CSV snapshots to immutable Bronze objects."""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path


REQUIRED = {
    "Listings.csv": {"listing_id", "host_id", "city", "price"},
    "Reviews.csv": {"listing_id", "review_id", "date", "reviewer_id"},
}


def checksum_and_rows(path: Path, required: set[str]) -> tuple[str, int]:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    with path.open("r", encoding="utf-8-sig", errors="replace", newline="") as source:
        reader = csv.reader(source)
        header = next(reader, None)
        if not header or not required.issubset(set(header)):
            missing = sorted(required - set(header or []))
            raise ValueError(f"{path.name}: missing required columns {missing}")
        return digest.hexdigest(), sum(1 for _ in reader)


def client(endpoint: str):
    import boto3
    from botocore.client import Config
    return boto3.client("s3", endpoint_url=endpoint, aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
                        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"], region_name=os.getenv("AWS_REGION", "us-east-1"),
                        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}))


def object_matches(s3, bucket: str, key: str, size: int, sha: str) -> bool:
    try:
        head = s3.head_object(Bucket=bucket, Key=key)
        return head["ContentLength"] == size and head.get("Metadata", {}).get("sha256") == sha
    except s3.exceptions.ClientError as error:
        if error.response["Error"]["Code"] in {"404", "NoSuchKey", "NotFound"}:
            return False
        raise


def matching_manifest(s3, bucket: str, key: str, snapshot_id: str, sources: list[dict]) -> dict | None:
    """Return the immutable manifest when its source identities match exactly."""
    try:
        existing = json.loads(s3.get_object(Bucket=bucket, Key=key)["Body"].read())
    except s3.exceptions.ClientError as error:
        if error.response["Error"]["Code"] in {"404", "NoSuchKey", "NotFound"}:
            return None
        raise
    expected = [(item["filename"], item["sha256"], item["byte_size"], item["logical_rows"], item["object_path"])
                for item in sources]
    actual = [(item.get("filename"), item.get("sha256"), item.get("byte_size"), item.get("logical_rows"), item.get("object_path"))
              for item in existing.get("sources", [])]
    if existing.get("snapshot_id") != snapshot_id or actual != expected or existing.get("status") != "complete":
        raise RuntimeError(f"existing manifest identity does not match {snapshot_id}")
    return existing


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", default=os.getenv("DATA_DIR", "data"))
    parser.add_argument("--bucket", default=os.getenv("BRONZE_BUCKET", "bronze"))
    parser.add_argument("--endpoint", default=os.getenv("S3_ENDPOINT", "http://localhost:9000"))
    parser.add_argument("--run-id", default=os.getenv("RUN_ID", datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")))
    args = parser.parse_args()
    s3 = client(args.endpoint)
    root = Path(args.data_dir)
    # A Bronze snapshot is an atomic input set, not an individual file.  Compute
    # every source identity before publishing so Spark can read both CSVs from
    # one immutable prefix on an idempotent retry.
    prepared = []
    for filename, required in REQUIRED.items():
        path = root / filename
        if not path.is_file() or path.stat().st_size == 0:
            raise FileNotFoundError(f"required non-empty source missing: {path}")
        sha, rows = checksum_and_rows(path, required)
        prepared.append((filename, path, sha, rows))
    combined = hashlib.sha256("".join(sha for _, _, sha, _ in prepared).encode()).hexdigest()[:20]
    entries = []
    for filename, path, sha, rows in prepared:
        key = f"snapshots/{combined}/{filename}"
        if not object_matches(s3, args.bucket, key, path.stat().st_size, sha):
            s3.upload_file(str(path), args.bucket, key, ExtraArgs={"Metadata": {"sha256": sha, "logical_rows": str(rows)}})
            if not object_matches(s3, args.bucket, key, path.stat().st_size, sha):
                raise RuntimeError(f"post-upload verification failed for {key}")
        entries.append({"dataset": filename.removesuffix(".csv").lower(), "filename": filename, "snapshot_id": combined,
                        "object_path": f"s3://{args.bucket}/{key}", "byte_size": path.stat().st_size, "sha256": sha,
                        "logical_rows": rows, "ingestion_mode": "batch"})
    manifest = {"run_id": args.run_id, "snapshot_id": combined, "status": "complete", "created_at": datetime.now(timezone.utc).isoformat(), "sources": entries}
    manifest_key = f"manifests/{combined}.json"
    existing = matching_manifest(s3, args.bucket, manifest_key, combined, entries)
    if existing is not None:
        manifest = existing
    else:
        body = json.dumps(manifest, sort_keys=True).encode()
        s3.put_object(Bucket=args.bucket, Key=manifest_key, Body=body, ContentType="application/json", Metadata={"sha256": hashlib.sha256(body).hexdigest()})
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()
