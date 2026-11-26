select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      



select
    1
from "iceberg"."silver"."stg_listings"

where not(price price >= 0)


      
    ) dbt_internal_test