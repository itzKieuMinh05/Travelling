



select
    1
from "iceberg"."silver"."stg_listings"

where not(price price >= 0)

