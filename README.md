# Travelling Airbnb Lakehouse

Luồng mặc định: CSV → MinIO Bronze immutable snapshot → Spark/Iceberg Silver
→ Trino/dbt Gold → Superset. Kafka là replay lịch sử tùy chọn, at-least-once.

Lưu ý runtime hiện tại: các image MinIO gốc đã bị rút khỏi Docker Hub và Quay
yêu cầu xác thực trong môi trường này. Compose dùng RustFS 1.0.0, một S3-compatible
fallback cục bộ, dưới service DNS `minio`; trạng thái này phải được kiểm thử lại
khi chuyển về MinIO chính thức.

## Điều kiện và dữ liệu

Cần Docker Engine đang chạy, Docker Compose v2 hoặc docker-compose, Python
3.11+. Đặt bốn file nguồn trong data/, không commit chúng. Sao chép
.env.example thành .env và đổi secret trước khi dùng ngoài máy cá nhân.

~~~powershell
python scripts/profile_sources.py
python -m unittest discover -s tests -v
docker-compose config --quiet
~~~

## Chạy batch

~~~powershell
docker-compose up -d postgres minio minio-init gravitino spark-master trino
$env:AWS_ACCESS_KEY_ID='minioadmin'
$env:AWS_SECRET_ACCESS_KEY='...'
python scripts/ingest_batch.py --endpoint http://localhost:9000

# thay SNAPSHOT_ID bằng giá trị trong manifest
docker-compose --profile jobs run --rm spark-job --master local[2] /opt/spark-apps/bronze_to_silver.py --snapshot-id SNAPSHOT_ID

docker-compose --profile tools run --rm dbt deps
docker-compose --profile tools run --rm dbt debug
docker-compose --profile tools run --rm dbt build
~~~

Chỉ công bố Gold khi dbt build và iceberg.quality.reconciliation đạt.
Rerun cùng file tái dùng object/manifest cùng hash; file đổi nội dung tạo
snapshot mới. Không trộn snapshot.

## Truy vấn và BI

Trino lắng nghe ở 127.0.0.1:8083; catalog iceberg, schema gold.

~~~powershell
docker-compose --profile bi up -d superset
~~~

Dashboard chỉ dùng Gold. Giá là nội tệ theo quốc gia nên không xếp hạng giữa
các thành phố khi không có tỷ giá. Review count không phải booking, doanh thu,
occupancy hay demand.

## Kafka tùy chọn

~~~powershell
docker-compose --profile kafka up -d
python pipeline/ingestion/producer.py --bootstrap localhost:9092
python pipeline/ingestion/consumer.py --bootstrap localhost:9092 --max-records 10000
~~~

Consumer ghi replay ID/topic/partition/offset range, xác minh object trước khi
commit offset. Đây không phải exactly-once.

## Vận hành và phục hồi

PROGRESS.md phân biệt fixture, cục bộ và runtime. docker-compose down không
xóa volume. Chỉ dùng down --volumes sau khi sao lưu và thật sự muốn xóa
catalog/MinIO metadata. Benchmark chỉ được ghi khi đã đo với hash nguồn,
giới hạn tài nguyên và ít nhất ba lần chạy.
