select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select city
from "iceberg"."gold"."mart_city_pricing"
where city is null



      
    ) dbt_internal_test