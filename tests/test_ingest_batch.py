import csv
import hashlib
import importlib.util
import tempfile
import unittest
from pathlib import Path

SPEC = importlib.util.spec_from_file_location("ingest_batch", Path(__file__).parents[1] / "scripts" / "ingest_batch.py")
ingest = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(ingest)


class BatchIngestionTests(unittest.TestCase):
    def test_counts_logical_csv_records_with_quoted_newline(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "Listings.csv"
            path.write_text('listing_id,host_id,city,price,name\n1,9,Paris,10,"two\nlines"\n', encoding="utf-8")
            digest, rows = ingest.checksum_and_rows(path, ingest.REQUIRED[path.name])
            self.assertEqual(rows, 1)
            self.assertEqual(digest, hashlib.sha256(path.read_bytes()).hexdigest())

    def test_rejects_wrong_header(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "Reviews.csv"
            path.write_text("review_id,date\n1,2020-01-01\n", encoding="utf-8")
            with self.assertRaises(ValueError):
                ingest.checksum_and_rows(path, ingest.REQUIRED[path.name])
