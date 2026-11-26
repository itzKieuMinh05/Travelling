#!/bin/bash
set -euo pipefail
base=http://gravitino:8090
for _ in $(seq 1 60); do curl --fail --silent "$base/api/version" >/dev/null && break; sleep 2; done
curl --fail --silent "$base/api/version" >/dev/null
curl --silent "$base/api/metalakes/metalake" | grep -q '"code":0' || curl --fail --silent -X POST -H 'Content-Type: application/json' -d '{"name":"metalake","properties":{}}' "$base/api/metalakes" >/dev/null
curl --silent "$base/api/metalakes/metalake/catalogs/airbnb_s3" | grep -q '"code":0' || curl --fail --silent -X POST -H 'Accept: application/vnd.gravitino.v1+json' -H 'Content-Type: application/json' -d '{ "name":"airbnb_s3", "type":"RELATIONAL", "provider":"lakehouse-iceberg", "properties":{ "uri":"jdbc:postgresql://postgres:5432/airflow", "catalog-backend":"jdbc", "warehouse":"s3://iceberg-warehouse/", "jdbc-user":"airflow", "jdbc-password":"airflow", "jdbc-driver":"org.postgresql.Driver", "io-impl":"org.apache.iceberg.aws.s3.S3FileIO", "s3.endpoint":"http://minio:9000", "s3.access-key-id":"minioadmin", "s3.secret-access-key":"minioadmin", "s3.path-style-access":"true", "client.region":"us-east-1"} }' "$base/api/metalakes/metalake/catalogs" >/dev/null
