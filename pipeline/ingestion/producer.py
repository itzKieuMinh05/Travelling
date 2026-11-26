"""Optional bounded Kafka replay for an existing CSV snapshot.

This producer is at-least-once. A record is counted only after broker ACK.
"""
from __future__ import annotations
import argparse
import csv
import hashlib
import json
import time
from pathlib import Path
from kafka import KafkaProducer


def source_identity(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()[:20]


def make_producer(bootstrap: str) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap, acks="all", retries=5,
        linger_ms=20, compression_type="gzip", max_in_flight_requests_per_connection=1,
        key_serializer=lambda value: str(value).encode("utf-8"),
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8"),
    )


def publish_csv(producer, path: Path, topic: str, key_field: str, batch_size: int, delay: float) -> int:
    replay_id = source_identity(path)
    acknowledged = 0
    pending = []
    with path.open(encoding="utf-8-sig", errors="replace", newline="") as handle:
        reader = csv.DictReader(handle)
        for source_row, row in enumerate(reader, start=1):
            key = row.get(key_field)
            if not key:
                raise ValueError(f"{path.name}: missing {key_field} at logical row {source_row}")
            payload = {"_replay_id": replay_id, "_source_row": source_row, "payload": row}
            pending.append(producer.send(topic, key=key, value=payload))
            if len(pending) >= batch_size:
                for future in pending:
                    future.get(timeout=60)
                    acknowledged += 1
                pending.clear()
                if delay:
                    time.sleep(delay)
        for future in pending:
            future.get(timeout=60)
            acknowledged += 1
    producer.flush(timeout=60)
    return acknowledged


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", default="data")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--delay-seconds", type=float, default=0)
    args = parser.parse_args()
    producer = make_producer(args.bootstrap)
    try:
        root = Path(args.data_dir)
        for filename, topic, key in (("Listings.csv", "airbnb.listings.raw", "listing_id"), ("Reviews.csv", "airbnb.reviews.raw", "review_id")):
            count = publish_csv(producer, root / filename, topic, key, args.batch_size, args.delay_seconds)
            print(json.dumps({"topic": topic, "acknowledged": count}))
    finally:
        producer.close()


if __name__ == "__main__":
    main()
