
    
    

with all_values as (

    select
        room_type as value_field,
        count(*) as n_records

    from "iceberg"."silver"."stg_listings"
    group by room_type

)

select *
from all_values
where value_field not in (
    'Entire place','Private room','Hotel room','Shared room'
)


