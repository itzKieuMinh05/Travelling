select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select room_type
from "iceberg"."gold"."mart_city_pricing"
where room_type is null



      
    ) dbt_internal_test