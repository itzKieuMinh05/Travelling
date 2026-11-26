# Benchmark status

No performance claim has been recorded. Docker Engine was unavailable on
2026-11-26, so neither container resource usage nor Spark/Trino/dbt timings
could be measured. Run the commands in `README.md` on a machine with Docker
Engine, record the source hashes from `artifacts/source_profile.json`, and run
each chosen size three times under documented resource limits before comparing
batch with the optional Kafka replay.
