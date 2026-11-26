



select
    1
from "iceberg"."gold"."mart_city_pricing"

where not(avg_price > 0)

