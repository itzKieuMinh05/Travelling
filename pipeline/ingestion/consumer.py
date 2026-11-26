"""Optional Kafka replay consumer with durable-before-commit semantics.

Each object name includes replay identity, topic, partition and offset range.
Retries may replay records but cannot overwrite a different offset range; this
is at-least-once delivery, not exactly-once.
"""
from __future__ import annotations
import argparse
import hashlib
import json
import os
from collections import defaultdict
from kafka import KafkaConsumer, TopicPartition


def s3_client(endpoint):
    import boto3
    from botocore.client import Config
    return boto3.client("s3", endpoint_url=endpoint, aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"], region_name=os.getenv("AWS_REGION", "us-east-1"),
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}))


def flush_partition(s3, bucket, messages):
    first, last = messages[0], messages[-1]
    replay_id = first.value["_replay_id"]
    if any(message.value["_replay_id"] != replay_id for message in messages):
        raise ValueError("cannot mix replay identities in one Bronze object")
    records = [{"kafka": {"topic": m.topic, "partition": m.partition, "offset": m.offset},
                "source": m.value} for m in messages]
    body = b"".join(json.dumps(record, ensure_ascii=False, separators=(",", ":")).encode("utf-8") + b"\n" for record in records)
    sha = hashlib.sha256(body).hexdigest()
    key = f"kafka/{replay_id}/{first.topic}/partition={first.partition}/offset={first.offset:020d}-{last.offset:020d}.jsonl"
    try:
        head = s3.head_object(Bucket=bucket, Key=key)
        if head["ContentLength"] != len(body) or head.get("Metadata", {}).get("sha256") != sha:
            raise RuntimeError(f"existing key does not match durable replay batch: {key}")
    except s3.exceptions.ClientError as error:
        if error.response["Error"]["Code"] not in {"404", "NoSuchKey", "NotFound"}:
            raise
        s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/x-ndjson",
                      Metadata={"sha256": sha, "replay_id": replay_id, "first_offset": str(first.offset), "last_offset": str(last.offset)})
    return TopicPartition(first.topic, first.partition), last.offset + 1


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--endpoint", default=os.getenv("S3_ENDPOINT", "http://localhost:9000"))
    parser.add_argument("--bucket", default=os.getenv("BRONZE_BUCKET", "bronze"))
    parser.add_argument("--group-id", default="bronze-writer-v2")
    parser.add_argument("--max-records", type=int, required=True, help="Bounded replay count; do not use idle timeout as completion.")
    parser.add_argument("--flush-every", type=int, default=5000)
    args = parser.parse_args()
    consumer = KafkaConsumer("airbnb.listings.raw", "airbnb.reviews.raw", bootstrap_servers=args.bootstrap, group_id=args.group_id,
        enable_auto_commit=False, auto_offset_reset="earliest", value_deserializer=lambda value: json.loads(value.decode("utf-8")),
        max_poll_records=args.flush_every)
    s3, buffers, written = s3_client(args.endpoint), defaultdict(list), 0
    try:
        while written < args.max_records:
            records = consumer.poll(timeout_ms=5000, max_records=min(args.flush_every, args.max_records - written))
            if not records:
                raise TimeoutError("bounded replay ended before target record count was read")
            for partition, messages in records.items():
                buffers[partition].extend(messages)
                if len(buffers[partition]) >= args.flush_every:
                    partition, next_offset = flush_partition(s3, args.bucket, buffers.pop(partition))
                    consumer.commit({partition: next_offset})
                    written += args.flush_every
        for partition, messages in list(buffers.items()):
            if messages:
                partition, next_offset = flush_partition(s3, args.bucket, messages)
                consumer.commit({partition: next_offset})
                written += len(messages)
    finally:
        consumer.close()
    print(json.dumps({"durably_persisted_records": written}))


if __name__ == "__main__":
    main()
