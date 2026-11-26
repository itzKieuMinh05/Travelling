"""Small internal-only, bounded job runner for Airflow.

It accepts no shell command from the caller. Each request blocks until its
finite job exits and returns the captured tail, so Airflow can fail closed.
"""
from __future__ import annotations
import json
import os
import subprocess
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        query = parse_qs(urlparse(self.path).query)
        if self.path.startswith("/ingest"):
            command = ["python3", "/opt/scripts/ingest_batch.py", "--data-dir", "/opt/data", "--endpoint", "http://minio:9000"]
        elif self.path.startswith("/silver"):
            snapshot_id = query.get("snapshot_id", [""])[0]
            if not snapshot_id or any(char not in "0123456789abcdef" for char in snapshot_id):
                self.respond(400, {"error": "snapshot_id must be a lowercase hexadecimal identity"})
                return
            command = ["/opt/spark/bin/spark-submit", "--master", "local[2]", "/opt/spark-apps/bronze_to_silver.py", "--snapshot-id", snapshot_id]
        else:
            self.respond(404, {"error": "known endpoints: /ingest, /silver?snapshot_id=<id>"})
            return
        result = subprocess.run(command, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=os.environ.copy())
        body = {"returncode": result.returncode, "output_tail": result.stdout[-8000:]}
        if self.path.startswith("/ingest") and result.returncode == 0:
            try:
                body["snapshot_id"] = json.loads(result.stdout)["snapshot_id"]
            except (json.JSONDecodeError, KeyError):
                result = subprocess.CompletedProcess(command, 1, result.stdout + "\nmanifest response was not valid JSON")
                body["returncode"] = 1
        self.respond(200 if result.returncode == 0 else 500, body)

    def respond(self, status, body):
        encoded = json.dumps(body).encode()
        self.send_response(status); self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded))); self.end_headers(); self.wfile.write(encoded)

    def log_message(self, format, *args):
        return


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8090), Handler).serve_forever()
