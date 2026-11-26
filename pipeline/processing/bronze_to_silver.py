"""Validate a single immutable Bronze snapshot and publish Silver Iceberg tables."""
from __future__ import annotations
import argparse
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructField, StructType, StringType

LISTING_COLUMNS = "listing_id name host_id host_since host_location host_response_time host_response_rate host_acceptance_rate host_is_superhost host_total_listings_count host_has_profile_pic host_identity_verified neighbourhood district city latitude longitude property_type room_type accommodates bedrooms amenities price minimum_nights maximum_nights review_scores_rating review_scores_accuracy review_scores_cleanliness review_scores_checkin review_scores_communication review_scores_location review_scores_value instant_bookable".split()
REVIEW_COLUMNS = "listing_id review_id date reviewer_id".split()

def string_schema(columns):
    return StructType([StructField(c, StringType(), True) for c in columns])

def create_spark():
    return (SparkSession.builder.appName("airbnb-bronze-to-silver")
      .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
      .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
      .config("spark.sql.catalog.iceberg.type", "rest")
      .config("spark.sql.catalog.iceberg.uri", "http://gravitino:9001/iceberg")
      .config("spark.sql.catalog.iceberg.prefix", "airbnb_s3")
      .config("spark.sql.catalog.iceberg.warehouse", "airbnb_s3")
      .config("spark.sql.catalog.iceberg.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
      .config("spark.sql.catalog.iceberg.s3.endpoint", "http://minio:9000")
      .config("spark.sql.catalog.iceberg.s3.path-style-access", "true")
      .config("spark.sql.catalog.iceberg.s3.access-key-id", "minioadmin")
      .config("spark.sql.catalog.iceberg.s3.secret-access-key", "minioadmin")
      # Bronze is read through Hadoop's s3a:// connector; this is independent
      # from Iceberg's S3FileIO configuration above.
      .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
      .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
      .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
      .config("spark.hadoop.fs.s3a.path.style.access", "true")
      .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
      .config("spark.sql.session.timeZone", "UTC").getOrCreate())

def bool_col(name):
    return F.when(F.lower(F.trim(F.col(name))).isin("t", "true", "1", "yes"), True).when(F.lower(F.trim(F.col(name))).isin("f", "false", "0", "no"), False)

def deduplicate_valid(frame, key, invalid):
    staged = frame.withColumn("quarantine_reason", invalid)
    valid = staged.filter(F.col("quarantine_reason").isNull())
    stable = F.sha2(F.to_json(F.struct(*[F.col(c) for c in frame.columns])), 256)
    window = Window.partitionBy(key).orderBy(stable)
    accepted = valid.withColumn("_rn", F.row_number().over(window)).filter("_rn = 1").drop("_rn", "quarantine_reason")
    duplicates = valid.withColumn("_rn", F.row_number().over(window)).filter("_rn > 1").withColumn("quarantine_reason", F.lit("duplicate_primary_key")).drop("_rn")
    return accepted, staged.filter(F.col("quarantine_reason").isNotNull()).unionByName(duplicates)

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot-id", required=True)
    parser.add_argument("--bronze-prefix", default="s3a://bronze/snapshots")
    args = parser.parse_args()
    spark = create_spark(); spark.sparkContext.setLogLevel("WARN")
    prefix = f"{args.bronze_prefix}/{args.snapshot_id}"
    read = lambda name, cols: (spark.read.option("header", True).option("multiLine", True)
        # The source encodes quotes inside JSON-like amenities as doubled CSV
        # quotes (for example ""Heating""); Spark's default backslash escape
        # would reject otherwise valid rows.
        .option("quote", '"').option("escape", '"').option("mode", "FAILFAST")
        .schema(string_schema(cols)).csv(f"{prefix}/{name}.csv"))
    raw_l, raw_r = read("Listings", LISTING_COLUMNS), read("Reviews", REVIEW_COLUMNS)
    listings = (raw_l.withColumn("listing_id", F.col("listing_id").cast("long")).withColumn("host_id", F.col("host_id").cast("long"))
      .withColumn("price", F.regexp_replace("price", "[$,]", "").cast("decimal(18,2)")).withColumn("latitude", F.col("latitude").cast("double")).withColumn("longitude", F.col("longitude").cast("double"))
      .withColumn("host_since", F.to_date("host_since", "yyyy-MM-dd")).withColumn("host_response_rate_pct", F.regexp_extract("host_response_rate", r"([0-9]+(?:\.[0-9]+)?)", 1).cast("double"))
      .withColumn("host_acceptance_rate_pct", F.regexp_extract("host_acceptance_rate", r"([0-9]+(?:\.[0-9]+)?)", 1).cast("double"))
      .withColumn("host_is_superhost", bool_col("host_is_superhost")).withColumn("host_has_profile_pic", bool_col("host_has_profile_pic")).withColumn("host_identity_verified", bool_col("host_identity_verified")).withColumn("instant_bookable", bool_col("instant_bookable"))
      .withColumn("snapshot_id", F.lit(args.snapshot_id)))
    bad_listing = F.when(F.col("listing_id").isNull(), "invalid_listing_id").when(F.trim(F.coalesce(F.col("city"), F.lit(""))) == "", "missing_city").when(F.col("price").isNull() | (F.col("price") < 0), "invalid_price").when(~F.col("latitude").between(-90, 90) | ~F.col("longitude").between(-180, 180), "invalid_coordinates")
    listings, rejected_l = deduplicate_valid(listings, "listing_id", bad_listing)
    reviews = (raw_r.withColumn("review_id", F.col("review_id").cast("long")).withColumn("listing_id", F.col("listing_id").cast("long")).withColumn("review_date", F.to_date("date", "yyyy-MM-dd")).drop("date", "reviewer_id").withColumn("snapshot_id", F.lit(args.snapshot_id)))
    reviews, rejected_r = deduplicate_valid(reviews, "review_id", F.when(F.col("review_id").isNull(), "invalid_review_id").when(F.col("listing_id").isNull(), "invalid_listing_id").when(F.col("review_date").isNull(), "invalid_review_date"))
    orphan = reviews.join(listings.select("listing_id"), "listing_id", "left_anti").withColumn("quarantine_reason", F.lit("orphan_listing"))
    reviews = reviews.join(listings.select("listing_id"), "listing_id", "left_semi").withColumn("review_year", F.year("review_date")).withColumn("review_month", F.month("review_date"))
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.silver"); spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.quality")
    listings.writeTo("iceberg.silver.listings").using("iceberg").tableProperty("format-version", "2").createOrReplace()
    reviews.writeTo("iceberg.silver.reviews").using("iceberg").partitionedBy(F.years("review_date")).createOrReplace()
    rejected_l.unionByName(rejected_r, allowMissingColumns=True).unionByName(orphan, allowMissingColumns=True).writeTo("iceberg.quality.quarantine").using("iceberg").createOrReplace()
    metrics = [("listings_raw", raw_l.count()), ("listings_accepted", listings.count()), ("listings_rejected_or_duplicate", rejected_l.count()), ("reviews_raw", raw_r.count()), ("reviews_accepted", reviews.count()), ("reviews_rejected_duplicate_or_orphan", rejected_r.count() + orphan.count())]
    spark.createDataFrame([(args.snapshot_id, n, int(v)) for n, v in metrics], "snapshot_id string, metric string, value long").writeTo("iceberg.quality.reconciliation").using("iceberg").createOrReplace()
    print(metrics); spark.stop()

if __name__ == "__main__":
    main()
