# Superset assets

Build the image in this directory to obtain the pinned Trino SQLAlchemy driver.
Create a Trino connection using `trino://dbt@trino:8080/iceberg/gold` and create
datasets only from these Gold tables:

- `mart_city_pricing`: Market Overview and Pricing.
- `mart_host_performance`: Host view.
- `mart_review_trends`: Review Trends.
- `quality.reconciliation` (read-only): Data Quality.

Use city/room type/date filters only where they preserve each model's grain.
Do not expose listing names, host location, reviewer IDs, raw payloads, or claim
bookings/revenue/occupancy. Export the dashboard from Superset after it has been
created against a validated runtime and commit the export beside this file.
