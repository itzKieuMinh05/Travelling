"""Bounded-memory source profiler for the Airbnb CSV snapshot."""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
from collections import Counter
from pathlib import Path


def profile(path: Path, key: str, date_column: str | None = None) -> dict:
    digest = hashlib.sha256()
    with path.open("rb") as raw:
        for block in iter(lambda: raw.read(1024 * 1024), b""):
            digest.update(block)
    # Source has a small number of malformed UTF-8 bytes; replacement preserves
    # CSV record boundaries for profiling while the original object stays immutable.
    with path.open("r", encoding="utf-8-sig", errors="replace", newline="") as handle:
        reader = csv.DictReader(handle)
        if not reader.fieldnames:
            raise ValueError(f"{path} has no CSV header")
        rows = 0
        blank_key = 0
        keys = set()
        duplicates = 0
        cities: Counter[str] = Counter()
        dates: list[str] = []
        for row in reader:
            rows += 1
            value = (row.get(key) or "").strip()
            if not value:
                blank_key += 1
            elif value in keys:
                duplicates += 1
            else:
                keys.add(value)
            if "city" in row and row.get("city"):
                cities[row["city"].strip()] += 1
            if date_column and row.get(date_column):
                dates.append(row[date_column].strip())
    return {
        "file": path.name, "bytes": path.stat().st_size, "sha256": digest.hexdigest(),
        "header": reader.fieldnames, "logical_rows": rows, "blank_primary_key": blank_key,
        "duplicate_primary_key_occurrences": duplicates, "distinct_primary_keys": len(keys),
        "city_distribution": dict(cities.most_common()),
        "date_min": min(dates) if dates else None, "date_max": max(dates) if dates else None,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", default="data")
    parser.add_argument("--output", default="artifacts/source_profile.json")
    args = parser.parse_args()
    root = Path(args.data_dir)
    result = {
        "listings": profile(root / "Listings.csv", "listing_id"),
        "reviews": profile(root / "Reviews.csv", "review_id", "date"),
    }
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
