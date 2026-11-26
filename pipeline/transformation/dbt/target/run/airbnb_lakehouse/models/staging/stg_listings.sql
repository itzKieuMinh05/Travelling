
  
    

    create table "iceberg"."silver"."stg_listings__dbt_tmp"
      
      
    as (
      -- models/staging/stg_listings.sql
-- View nhẹ ngồi trên Silver Iceberg table



SELECT
    listing_id,
    name,
    host_id,
    host_since,
    host_is_superhost,
    host_response_rate_pct,
    host_acceptance_rate_pct,
    host_total_listings_count,
    host_identity_verified,
    neighbourhood,
    city,
    latitude,
    longitude,
    property_type,
    room_type,
    TRY_CAST(accommodates AS DOUBLE) AS accommodates,
    TRY_CAST(bedrooms AS DOUBLE) AS bedrooms,
    amenities,
    COALESCE(CARDINALITY(TRY(CAST(JSON_PARSE(amenities) AS ARRAY(JSON)))), 0) AS amenity_count,
    price,
    minimum_nights,
    maximum_nights,
    TRY_CAST(review_scores_rating AS DOUBLE) AS review_scores_rating,
    TRY_CAST(review_scores_accuracy AS DOUBLE) AS review_scores_accuracy,
    TRY_CAST(review_scores_cleanliness AS DOUBLE) AS review_scores_cleanliness,
    TRY_CAST(review_scores_checkin AS DOUBLE) AS review_scores_checkin,
    TRY_CAST(review_scores_communication AS DOUBLE) AS review_scores_communication,
    TRY_CAST(review_scores_location AS DOUBLE) AS review_scores_location,
    TRY_CAST(review_scores_value AS DOUBLE) AS review_scores_value,
    instant_bookable,
    CURRENT_TIMESTAMP AS ingested_at
FROM "iceberg"."silver"."listings"
WHERE listing_id IS NOT NULL
  AND price >= 0
    );

  