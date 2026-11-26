select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      



select
    1
from "iceberg"."gold"."mart_city_pricing"

where not(avg_price > 0)


      
    ) dbt_internal_test